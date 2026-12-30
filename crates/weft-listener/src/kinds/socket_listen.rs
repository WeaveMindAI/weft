//! Persistent bidirectional outbound WebSocket handler: parses the
//! kind's config and drives the shared [`crate::socket_engine`]. The
//! address is either static or minted per cycle by the declared
//! `connect` call; the optional connection (`SignalSpec.access`)
//! supplies the values the mint call and the frames interpolate, as the
//! process keeps them (`crate::reach`). The SERVICE protocol
//! (op-codes, envelopes) stays the author's concern, carried as the
//! literal frames and reply rules in the spec.

use std::collections::BTreeMap;

use anyhow::Result;
use async_trait::async_trait;
use base64::Engine as _;
use futures_util::FutureExt;
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use weft_core::access::spec::written_host_of;
use weft_core::outside::services::{for_owner, Outside};
use weft_core::outside::HostEntry;
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::socket_listen::interpolate_frame;
use weft_core::signal::{Signal, SocketFrame, SocketListen};

use weft_core::signal::listener_protocol::{ProcessOutcome, ProcessTarget};
use crate::registry::RegisteredSignal;
use crate::socket_engine::{self, CyclePlan, PrepareError};

use super::{BetweenFires, KindHandler, LiveCtx, SpawnCtx};
use weft_core::live::{LiveFeed, LiveItem};

pub struct SocketListenHandler;

#[async_trait]
impl KindHandler for SocketListenHandler {
    fn tag(&self) -> &'static str {
        SocketListen::TAG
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

    async fn spawn_task(
        &self,
        spec: &SignalSpec,
        _stored: super::RowState,
        ctx: SpawnCtx,
    ) -> Result<Option<JoinHandle<()>>> {
        let cfg: SocketListen = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed socket_listen spec: {e}"))?;
        let spec = spec.clone();
        let fire = ctx.fire.clone();
        let prepare_ctx = ctx.clone();
        let prepare = Box::new(move || {
            let cfg = cfg.clone();
            let spec = spec.clone();
            let ctx = prepare_ctx.clone();
            async move {
                let plan = prepare_cycle(&cfg, &spec, &ctx).await;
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
                // A socket event has no replay cursor; the delivery
                // outcome is already logged by the fire path.
                let _ = fire.fire(payload, "socket_listen").await;
            }
            .boxed()
        });
        Ok(Some(socket_engine::spawn(prepare, on_event, "socket_listen", super::serving_sink(&ctx))))
    }

    fn process_entry(&self, _sig: &RegisteredSignal, payload: Value) -> ProcessOutcome {
        ProcessOutcome { value: payload, target: ProcessTarget::Entry }
    }

    /// Nothing calls in, so there is no address to show: the display
    /// is what this signal is listening to and whether the loop
    /// holding it is healthy right now.
    fn live(&self, ctx: &LiveCtx<'_>) -> LiveFeed {
        let sig = ctx.sig;
        let cfg = match super::config_for_display::<SocketListen>(sig, "Listening to") {
            Ok(cfg) => cfg,
            Err(feed) => return feed,
        };
        // A socket whose gateway address is minted per connection has no
        // configured url at all (`validate` refuses having both), so the
        // line says that; the engine's state line below says whether
        // the socket it minted is up.
        let mut items: Vec<LiveItem> = match super::configured_url_item("Listening to", &cfg.url) {
            Some(item) => vec![item],
            None => vec![LiveItem::text(
                "Listening to",
                "an address minted for each connection",
            )],
        };
        items.extend(super::serving_item(sig));
        LiveFeed::new(items)
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// Build one connect cycle's plan: resolve the connection (when one
/// is set), mint the address (when the spec declares a mint call),
/// and prepare the frames, interpolating the resolved values into
/// text frames so a handshake can carry a fresh credential.
async fn prepare_cycle(
    cfg: &SocketListen,
    spec: &SignalSpec,
    ctx: &SpawnCtx,
) -> Result<CyclePlan, PrepareError> {
    let (values, fresh, outside): (BTreeMap<String, String>, bool, Outside) = match &spec.access {
        None => (BTreeMap::new(), false, for_owner().clone()),
        Some(access) => {
            let resolved = crate::listener_access::resolve(access, ctx)
                .await
                .map_err(PrepareError::of_resolve)?;
            // An address the mint answers with is judged as whoever
            // connected it, unless it stays on the host that minted it.
            let named = match &cfg.minted.connect {
                Some(call) => written_host_of(&call.url, &call.auth),
                None => HostEntry::of_address(&cfg.url),
            };
            let outside = crate::listener_access::outside_of(&resolved.source, &spec.written_hosts, named);
            let mut v = resolved.source.values;
            v.extend(resolved.source.recipe_values);
            (v, resolved.fresh, outside)
        }
    };

    let url = match (&cfg.minted.connect, &spec.access) {
        (None, _) => cfg.url.clone(),
        (Some(_), Some(_)) => socket_engine::mint_signed_in(&outside, &cfg.minted, &values, fresh, ctx).await?,
        (Some(_), None) => socket_engine::mint_socket_url(&outside, &cfg.minted, &values).await?,
    };

    Ok(CyclePlan {
        url,
        outside,
        handshake: prepare_frame(cfg.handshake.as_ref(), &values)?,
        heartbeat: prepare_frame(cfg.heartbeat.as_ref(), &values)?,
        heartbeat_secs: cfg.heartbeat_secs,
        replies: cfg.minted.replies.clone(),
    })
}

/// A spec frame as a wire message. Text bodies interpolate the
/// resolved values through the LENIENT placeholder grammar (frames
/// are JSON text full of literal braces, so the strict template
/// grammar cannot carry them); binary frames carry base64 and
/// interpolate nothing. A bad frame is fatal: retrying spins on the
/// same config.
fn prepare_frame(
    frame: Option<&SocketFrame>,
    values: &BTreeMap<String, String>,
) -> Result<Option<Message>, PrepareError> {
    let Some(frame) = frame else { return Ok(None) };
    Ok(Some(match frame {
        SocketFrame::Text { body } => Message::Text(
            interpolate_frame(body, values)
                .map_err(|e| PrepareError::Fatal(anyhow::anyhow!(e)))?
                .into(),
        ),
        SocketFrame::Binary { base64 } => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(base64)
                .map_err(|e| {
                    PrepareError::Fatal(anyhow::anyhow!(
                        "socket_listen binary frame is not valid base64: {e}"
                    ))
                })?;
            Message::Binary(bytes.into())
        }
    }))
}

inventory::submit!(&SocketListenHandler as &dyn KindHandler);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_frames_interpolate_the_resolved_values() {
        let values = BTreeMap::from([("token".to_string(), "xoxb-1".to_string())]);
        let m = prepare_frame(
            Some(&SocketFrame::Text { body: r#"{"auth":"{token}"}"#.into() }),
            &values,
        )
        .ok()
        .flatten()
        .unwrap();
        assert!(matches!(m, Message::Text(t) if t == r#"{"auth":"xoxb-1"}"#));

        // A frame naming a value nobody resolved is fatal, never a
        // silent literal-brace handshake.
        let bad = prepare_frame(
            Some(&SocketFrame::Text { body: "{missing}".into() }),
            &BTreeMap::new(),
        );
        assert!(matches!(bad, Err(PrepareError::Fatal(_))));
    }

    #[test]
    fn binary_frames_decode_base64() {
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8, 2, 3]);
        let m = prepare_frame(Some(&SocketFrame::Binary { base64: b64 }), &BTreeMap::new())
            .ok()
            .flatten()
            .unwrap();
        assert!(matches!(m, Message::Binary(b) if b == vec![1, 2, 3]));
    }

    #[test]
    fn inbound_payload_shapes() {
        use crate::socket_engine::inbound_payload;
        assert_eq!(
            inbound_payload(Message::Text("{\"a\":1}".into())).unwrap(),
            serde_json::json!({"a": 1})
        );
        assert_eq!(
            inbound_payload(Message::Text("hello".into())).unwrap(),
            Value::String("hello".into())
        );
        assert!(inbound_payload(Message::Ping(Default::default())).is_none());
    }
}
