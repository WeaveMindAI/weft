//! Layer-3 contract tests for the provider_events serving side: the
//! real listener code (registration, transport decision, the shared
//! socket engine, the pre-fire filter) wired against hand-rolled
//! fakes of its I/O: a fake broker (the listener-resolve route), a
//! fake provider (the socket-mint endpoint), a fake gateway (a real
//! in-process websocket server), and a fake task store recording the
//! fires the sink enqueued.

use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};

use weft_core::signal::{to_spec, Predicate, PredicateOp, ProviderEvents};
use weft_core::Access;
use weft_listener::kinds::bring_up;
use weft_listener::ListenerState;
use weft_listener::ListenerConfig;

// ---------- Fakes ----------

/// The task store: an entry's event never becomes a task, so nothing
/// here is asked to enqueue one.
struct FakeTasks;

#[async_trait::async_trait]
impl weft_task_wire::TaskStoreClient for FakeTasks {

    async fn enqueue_dedup(
        &self,
        _: weft_task_wire::tasks::NewTask,
    ) -> anyhow::Result<weft_task_wire::tasks::DedupOutcome> {
        unreachable!("an entry's event never becomes a task")
    }
    async fn wait_for_terminal(
        &self,
        _: uuid::Uuid,
        _: std::time::Duration,
    ) -> anyhow::Result<weft_task_wire::tasks::TaskOutcome> {
        unreachable!("not used by the serving side")
    }
}

/// One in-process websocket gateway: accepts a connection, sends the
/// frames the test scripts, records what came back up the socket.
struct FakeGateway {
    /// Frames the LISTENER sent up the socket (acks).
    received: Arc<Mutex<Vec<String>>>,
    /// How many sockets were opened to it. Every one of them drains the
    /// one downlink, so a frame goes to ONE open socket, whichever takes
    /// it first: what a provider does with several sockets of one
    /// credential.
    opened: Arc<std::sync::atomic::AtomicUsize>,
    url: String,
    /// Send test frames down the held socket.
    downlink: tokio::sync::mpsc::Sender<String>,
}

async fn spawn_gateway() -> FakeGateway {
    let received: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (tx, rx) = tokio::sync::mpsc::channel::<String>(16);
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received_srv = received.clone();
    let opened: Arc<std::sync::atomic::AtomicUsize> = Arc::default();
    let opened_srv = opened.clone();
    tokio::spawn(async move {
        // Serve every connection cycle (the engine reconnects), each
        // draining the shared downlink.
        while let Ok((stream, _)) = listener.accept().await {
            let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            opened_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (mut write, mut read) = ws.split();
            let rx = rx.clone();
            let received = received_srv.clone();
            tokio::spawn(async move {
                loop {
                    let mut guard = rx.lock().await;
                    tokio::select! {
                        frame = guard.recv() => {
                            drop(guard);
                            let Some(frame) = frame else { break };
                            if write
                                .send(tokio_tungstenite::tungstenite::Message::Text(frame.into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        up = read.next() => {
                            drop(guard);
                            match up {
                                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t))) => {
                                    received.lock().unwrap().push(t.as_str().to_owned());
                                }
                                Some(Ok(_)) => {}
                                _ => break,
                            }
                        }
                    }
                }
            });
        }
    });
    FakeGateway { received, opened, url: format!("ws://{addr}"), downlink: tx }
}

/// The fake broker + provider in one server: the listener-resolve
/// route (answering the connection's values + the events recipe) and
/// the socket-mint endpoint (answering the gateway's address,
/// recording the auth it saw). The mint answers once `mint_open` is
/// true, so a scenario can hold the socket back until every
/// subscription it registers has joined it.
struct FakeBroker {
    mint_auth_seen: Arc<Mutex<Vec<String>>>,
    mint_open: tokio::sync::watch::Sender<bool>,
    /// The events put in their trigger's queue (`/v1/door/park_fire`).
    parked: Arc<Mutex<Vec<Value>>>,
    /// While set, the trigger's queue takes nothing: the call fails.
    park_down: Arc<std::sync::atomic::AtomicBool>,
    /// While set, the trigger's queue of waiting events is full.
    park_full: Arc<std::sync::atomic::AtomicBool>,
    /// How many times an event was offered to the trigger's queue.
    park_asked: Arc<std::sync::atomic::AtomicUsize>,
    /// The signal rows the broker answers with (`/v1/signal/get_held`):
    /// what a signal no longer running here is read from.
    rows: Arc<Mutex<std::collections::HashMap<String, Value>>>,
    /// The connections (by id) an instance connected; the owner connected
    /// every other.
    instances: Arc<Mutex<Vec<String>>>,
}

async fn spawn_broker(gateway_url: String, multi_account: bool, mint_open: bool) -> (String, FakeBroker) {
    use axum::extract::State;
    use axum::routing::post;
    let mint_auth_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (open_tx, open_rx) = tokio::sync::watch::channel(mint_open);
    #[derive(Clone)]
    struct S {
        gateway_url: String,
        mint_auth_seen: Arc<Mutex<Vec<String>>>,
        mint_open: tokio::sync::watch::Receiver<bool>,
    }
    let parked: Arc<Mutex<Vec<Value>>> = Arc::default();
    let parked_srv = parked.clone();
    let park_down: Arc<std::sync::atomic::AtomicBool> = Arc::default();
    let park_asked: Arc<std::sync::atomic::AtomicUsize> = Arc::default();
    let park_full: Arc<std::sync::atomic::AtomicBool> = Arc::default();
    let (park_down_srv, park_full_srv, park_asked_srv) = (park_down.clone(), park_full.clone(), park_asked.clone());
    let rows: Arc<Mutex<std::collections::HashMap<String, Value>>> = Arc::default();
    let rows_srv = rows.clone();
    let instances: Arc<Mutex<Vec<String>>> = Arc::default();
    let instances_srv = instances.clone();
    let state = S { gateway_url, mint_auth_seen: mint_auth_seen.clone(), mint_open: open_rx };
    // The mint URL must be known before the recipe is written, and
    // the recipe is answered by this same server: bind first, then
    // build the app around the address.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let mint_url = format!("{base}/mint");
    let app = axum::Router::new()
        // An entry's event goes straight to its project's worker
        // (`FakeDoors`).
        .route(
            "/v1/signal/fire_target",
            post(|| async { axum::Json(json!({ "project_id": uuid::Uuid::nil(), "is_resume": false, "address": "http://worker.test" })) }),
        )
        .route(
            "/v1/signal/get_held",
            post(move |axum::Json(req): axum::Json<Value>| {
                let rows = rows_srv.clone();
                async move { axum::Json(json!({ "row": rows.lock().unwrap().get(req["token"].as_str().unwrap()).cloned() })) }
            }),
        )
        .route(
            "/v1/door/park_fire",
            post(move |axum::Json(req): axum::Json<Value>| {
                use axum::response::IntoResponse;
                use std::sync::atomic::Ordering::SeqCst;
                let parked = parked_srv.clone();
                park_asked_srv.fetch_add(1, SeqCst);
                let (down, full) = (park_down_srv.load(SeqCst), park_full_srv.load(SeqCst));
                async move {
                    if down {
                        return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "the queue's database is out of reach").into_response();
                    }
                    if full {
                        return axum::Json(json!("queue_full")).into_response();
                    }
                    parked.lock().unwrap().push(req);
                    axum::Json(json!("parked")).into_response()
                }
            }),
        )
        .route(
            "/v1/access/listener-resolve",
            post(move |State(s): State<S>, axum::Json(req): axum::Json<Value>| async move {
                assert_eq!(req["service"], "fakechat");
                let of_instance = instances_srv.lock().unwrap().iter().any(|id| req["access_id"] == json!(id));
                let connect = json!({
                    "url": mint_url,
                    "method": "POST",
                    "auth": [{ "kind": "header", "name": "Authorization",
                               "value": "Bearer {appToken}" }],
                    "captures": [{ "name": "url", "path": "url" }]
                });
                let replies = json!([{ "whenField": "envelope_id",
                                       "frame": "{\"envelope_id\":\"{value}\"}" }]);
                axum::Json(json!({
                    // The author typed the gateway's address, so the
                    // socket may be on their own network.
                    "values": { "token": "tok-api", "gateway": s.gateway_url },
                    "auth": [{ "kind": "header", "name": "Authorization",
                               "value": "Bearer {token}" }],
                    "recipe_values": { "appToken": "xapp-1" },
                    // The connection's own provider account, what an
                    // account-scoped subscriber is matched against on
                    // a multi-account socket.
                    "provider_account": "T1",
                    "connected_by": of_instance.then_some("user-42"),
                    // Two topics minting their socket with the same
                    // call, so they ride one socket, each saying which
                    // frames are its own.
                    "events": {
                        "messages": {
                            "fields": { "type": "type", "text": "text",
                                        "channel": "channel" },
                            "account": { "value": "team", "path": "team_id" },
                            "socket": {
                                "connect": connect,
                                "replies": replies,
                                "eventPath": "payload.event",
                                "frames": [{ "field": "payload.event", "op": "exists" }],
                                "multiAccount": multi_account
                            }
                        },
                        "clicks": {
                            "fields": { "action": "action" },
                            "account": { "value": "team", "path": "team_id" },
                            "socket": {
                                "connect": connect,
                                "replies": replies,
                                "eventPath": "payload",
                                "frames": [{ "field": "kind", "op": "eq", "value": "click" }],
                                "multiAccount": multi_account
                            }
                        }
                    }
                }))
            }),
        )
        .route(
            "/mint",
            post(|State(s): State<S>, headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                s.mint_auth_seen.lock().unwrap().push(auth);
                let mut open = s.mint_open.clone();
                open.wait_for(|open| *open).await.expect("the scenario holds the gate");
                axum::Json(json!({ "ok": true, "url": s.gateway_url }))
            }),
        )
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, weft_broker_client::line::server::with_line(app)).await.unwrap() });
    (base, FakeBroker { mint_auth_seen, mint_open: open_tx, parked, park_down, park_full, park_asked, rows, instances })
}

async fn wait_until(mut check: impl FnMut() -> bool, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !check() {
        if std::time::Instant::now() > deadline {
            panic!("timed out waiting for {what}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

// The whole dial-out path: register a subscription, watch the
// listener resolve the connection, mint the socket address WITH the
// recipe-named app token, ack the envelope, and fire ONLY the frames
// matching the subscription's filter, as the topic's named fields.
//
// Stress-looped by construction (spawned tasks + channels + a
// multi-thread runtime): each iteration runs a fully isolated
// scenario (its own process name, token, servers), so concurrent runs
// contend on the scheduler, never on each other's state.
weft_core::stress_test!(
    name: a_socket_subscription_serves_end_to_end,
    runs: 6,
    worker_threads: 4,
    async fn body() {
        run_scenario().await;
    }
);

/// One scenario's shared listener-side rig: the fake task store and the
/// listener every registration in the scenario goes through.
struct Rig {
    doors: Arc<FakeDoors>,
    state: ListenerState,
}

fn rig(run_id: &str, broker_base: String) -> Rig {
    let doors = Arc::new(FakeDoors::default());
    let state = ListenerState::new(
        ListenerConfig {
            // Per-run instance: the shared-socket registry keys on it,
            // so parallel iterations never share a socket.
            replica: format!("test-listener-{run_id}"),
            holds_here: true,
            holders: weft_listener::Holders::OnThisMachine,
        },
        Arc::new(FakeTasks),
        // The fake broker ignores the bearer.
        weft_broker_client::BrokerLink::new(
            broker_base,
            weft_broker_client::TokenSource::role(
                Arc::new(weft_process::FixedToken("test-token".into())),
                format!("test-listener-{run_id}"),
                weft_process::CoreRole::Listener,
            ),
        ),
        Arc::new(weft_platform_traits::FakeAlarm::new()),
        doors.clone(),
        weft_listener::HolderPlatform {
            news: Arc::new(weft_platform_traits::FakeHolderNews::default()),
            liveness: Arc::new(weft_platform_traits::OneProcessHolds),
        },
    );
    Rig { doors, state }
}

/// Register one subscription through the real registration path.
async fn register_subscription(
    rig: &Rig,
    token: &str,
    spec: weft_core::primitive::SignalSpec,
) {
    // Brought up from its row, the way a restarted listener does.
    bring_up(&rig.state, serde_json::from_value(subscription_row(token, &spec)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("registration succeeds");
}

/// The row a subscription's signal has in the database.
fn subscription_row(token: &str, spec: &weft_core::primitive::SignalSpec) -> Value {
    json!({
        "token": token, "tenant_id": "tenant-a", "for_instance": null, "node_id": "node-1",
        "spec_json": serde_json::to_string(spec).unwrap(), "is_resume": false, "run_id": null,
        "surface_kind": "internal", "mount_path": null, "mount_methods": [], "auth_kind": "none",
        "auth_config": null, "kind_state": {}, "kind_state_seq": 1, "holds": true, "serving": null
    })
}

async fn run_scenario() {
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let sig_token = format!("sig-{run_id}");
    let gateway = spawn_gateway().await;
    let (broker_base, broker) = spawn_broker(gateway.url.clone(), false, true).await;
    let rig = rig(&run_id, broker_base);
    let doors = rig.doors.clone();
    let registry = rig.state.registry.clone();

    let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
    let spec = to_spec(ProviderEvents::new(
        &access,
        "messages",
        vec![Predicate {
            field: "text".into(),
            op: PredicateOp::Contains,
            value: Some("weft".into()),
        }],
    ));
    register_subscription(&rig, &sig_token, spec).await;

    // The listener resolved the connection and minted the address
    // with the RECIPE-named app token, not the API token.
    wait_until(|| !broker.mint_auth_seen.lock().unwrap().is_empty(), "the mint call").await;
    assert_eq!(
        broker.mint_auth_seen.lock().unwrap()[0],
        "Bearer xapp-1",
        "the mint call authenticates with the recipe's app-level token"
    );

    // Send a matching event down the socket, wrapped in the envelope
    // the recipe unwraps, with an envelope_id to ack.
    gateway
        .downlink
        .send(
            json!({
                "envelope_id": "env-1",
                "payload": { "event": {
                    "type": "message", "channel": "C42",
                    "text": "hello weft", "team_id": "T1"
                }}
            })
            .to_string(),
        )
        .await
        .unwrap();

    wait_until(|| !doors.fired.lock().unwrap().is_empty(), "the matching fire").await;
    {
        let fires = doors.fired.lock().unwrap();
        assert_eq!(fires.len(), 1);
        let payload = &fires[0].payload;
        assert_eq!(
            *payload,
            json!({ "type": "message", "channel": "C42", "text": "hello weft" }),
            "the fire carries the topic's NAMED fields, nothing raw"
        );
        assert_eq!(fires[0].token, Value::String(sig_token.clone()));
    }

    // The envelope was acked on the socket, per the recipe's reply
    // rule.
    wait_until(|| !gateway.received.lock().unwrap().is_empty(), "the ack").await;
    assert_eq!(
        gateway.received.lock().unwrap()[0],
        r#"{"envelope_id":"env-1"}"#
    );

    // A NON-matching event (filter says text must contain "weft")
    // fires nothing.
    gateway
        .downlink
        .send(
            json!({
                "payload": { "event": {
                    "type": "message", "channel": "C42",
                    "text": "unrelated", "team_id": "T1"
                }}
            })
            .to_string(),
        )
        .await
        .unwrap();
    // A second MATCHING event proves the pipeline is still alive, so
    // the non-matching one above was genuinely filtered rather than
    // still in flight.
    gateway
        .downlink
        .send(
            json!({
                "payload": { "event": {
                    "type": "message", "channel": "C42",
                    "text": "weft again", "team_id": "T1"
                }}
            })
            .to_string(),
        )
        .await
        .unwrap();
    wait_until(|| doors.fired.lock().unwrap().len() >= 2, "the second matching fire").await;
    {
        let fires = doors.fired.lock().unwrap();
        assert_eq!(fires.len(), 2, "the non-matching frame fired nothing");
        assert_eq!(fires[1].payload["text"], "weft again");
    }

    // Unregistering (registry removal) aborts the per-signal task;
    // its drop guard leaves the socket share, and the LAST subscriber
    // leaving tears the shared engine down.
    registry.remove(&sig_token, weft_listener::registry::Registrations::All);
}

// A multi-account socket fails CLOSED: an account-scoped subscriber
// (its connection's provider account is "T1") hears a frame only when
// the frame PROVES it is T1's; another install's frame and a frame
// naming no account at all deliver nothing to it. An app-wide
// subscriber on the same socket hears everything.
weft_core::stress_test!(
    name: a_multi_account_socket_delivers_only_proven_own_account_frames,
    runs: 4,
    worker_threads: 4,
    async fn body() {
        run_multi_account_scenario().await;
    }
);

async fn run_multi_account_scenario() {
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let account_token = format!("sig-acct-{run_id}");
    let app_token = format!("sig-app-{run_id}");
    let gateway = spawn_gateway().await;
    let (broker_base, broker) = spawn_broker(gateway.url.clone(), true, false).await;
    let rig = rig(&run_id, broker_base);

    // Two subscriptions on the SAME connection (one shared socket):
    // one scoped to its own account, one app-wide.
    let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
    register_subscription(
        &rig,
        &account_token,
        to_spec(ProviderEvents::new(&access, "messages", Vec::new())),
    )
    .await;
    register_subscription(
        &rig,
        &app_token,
        to_spec(ProviderEvents::new(&access, "messages", Vec::new()).app_wide()),
    )
    .await;
    // A frame reaches the subscriptions on the socket when it arrives, so
    // the socket opens only once both have joined it (each settles its
    // transport right as it joins); else the first could hear a frame
    // before the second is there.
    let joined = |token: &str| {
        rig.state.registry.get(token).is_some_and(|sig| sig.serving.lock().transport.is_some())
    };
    wait_until(|| joined(&account_token) && joined(&app_token), "both subscriptions joining the socket").await;
    broker.mint_open.send(true).unwrap();

    let frame = |team: Option<&str>, text: &str| {
        let mut payload = json!({
            "event": { "type": "message", "channel": "C1", "text": text }
        });
        if let Some(team) = team {
            payload["team_id"] = Value::String(team.to_string());
        }
        json!({ "payload": payload }).to_string()
    };

    // Another install's frame: the app-wide subscriber hears it, the
    // account-scoped one must not.
    gateway.downlink.send(frame(Some("T2"), "other install")).await.unwrap();
    // A frame naming NO account: unknown must fail closed for the
    // account-scoped subscriber (and warn), never deliver.
    gateway.downlink.send(frame(None, "shapeless")).await.unwrap();
    // The subscriber's own account's frame: both hear it.
    gateway.downlink.send(frame(Some("T1"), "own install")).await.unwrap();

    wait_until(
        || rig.doors.fired.lock().unwrap().len() >= 4,
        "the four expected fires",
    )
    .await;
    let fires = rig.doors.fired.lock().unwrap();
    let of = |token: &str| -> Vec<String> {
        fires
            .iter()
            .filter(|f| f.token == Value::String(token.to_string()))
            .map(|f| f.payload["text"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(
        of(&app_token),
        vec!["other install", "shapeless", "own install"],
        "the app-wide subscriber hears every frame"
    );
    assert_eq!(
        of(&account_token),
        vec!["own install"],
        "the account-scoped subscriber hears only frames proven to be its own account's"
    );
    assert_eq!(fires.len(), 4, "nothing else fired");
}

// One credential, one socket. Two topics of one connection and a second
// connection holding the same app credential all ride ONE socket: the
// gateway hands each frame to one open socket, so a second socket would
// take frames from the first. Each frame reaches the subscriptions of
// the topic that declares it, on every connection, and is acknowledged
// once; a frame no topic takes starts nothing.
weft_core::stress_test!(
    name: topics_and_connections_on_one_credential_share_one_socket,
    runs: 4,
    worker_threads: 4,
    async fn body() {
        run_shared_credential_scenario().await;
    }
);

async fn run_shared_credential_scenario() {
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let messages_token = format!("sig-messages-{run_id}");
    let clicks_token = format!("sig-clicks-{run_id}");
    let other_token = format!("sig-other-{run_id}");
    let gateway = spawn_gateway().await;
    let (broker_base, broker) = spawn_broker(gateway.url.clone(), false, false).await;
    let rig = rig(&run_id, broker_base);

    // The fake broker answers the same app credential for every
    // connection: two connections of one app.
    let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
    let other_access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
    for (token, access, topic) in
        [(&messages_token, &access, "messages"), (&clicks_token, &access, "clicks"), (&other_token, &other_access, "messages")]
    {
        register_subscription(&rig, token, to_spec(ProviderEvents::new(access, topic, Vec::new()))).await;
    }
    // The socket opens once all three have joined, as in the
    // multi-account scenario.
    let joined = |token: &str| rig.state.registry.get(token).is_some_and(|sig| sig.serving.lock().transport.is_some());
    wait_until(|| [&messages_token, &clicks_token, &other_token].into_iter().all(|t| joined(t)), "all three joining the socket").await;
    broker.mint_open.send(true).unwrap();

    let message = |envelope: &str, text: &str| {
        json!({ "envelope_id": envelope, "payload": { "event": { "type": "message", "channel": "C1", "text": text } } }).to_string()
    };
    gateway.downlink.send(message("env-1", "first")).await.unwrap();
    gateway.downlink.send(json!({ "kind": "click", "envelope_id": "env-2", "payload": { "action": "approve" } }).to_string()).await.unwrap();
    // No topic takes this one: acknowledged, and nothing fires.
    gateway.downlink.send(json!({ "kind": "typing", "envelope_id": "env-3" }).to_string()).await.unwrap();
    gateway.downlink.send(message("env-4", "last")).await.unwrap();

    wait_until(|| rig.doors.fired.lock().unwrap().len() >= 5, "the five expected fires").await;
    wait_until(|| gateway.received.lock().unwrap().len() >= 4, "the four acks").await;
    {
        let fires = rig.doors.fired.lock().unwrap();
        let of = |token: &str| -> Vec<Value> {
            fires.iter().filter(|f| f.token == Value::String(token.to_string())).map(|f| f.payload.clone()).collect()
        };
        let both_messages =
            vec![json!({ "type": "message", "channel": "C1", "text": "first" }), json!({ "type": "message", "channel": "C1", "text": "last" })];
        assert_eq!(of(&messages_token), both_messages, "every message frame reaches the messages subscription");
        assert_eq!(of(&other_token), both_messages, "and the one of the other connection on the same credential");
        assert_eq!(of(&clicks_token), vec![json!({ "action": "approve" })], "the click reaches the clicks subscription alone");
        assert_eq!(fires.len(), 5, "nothing else fired");
    }
    assert_eq!(gateway.opened.load(std::sync::atomic::Ordering::SeqCst), 1, "one socket for the one credential");
    assert_eq!(broker.mint_auth_seen.lock().unwrap().len(), 1, "minted once");
    let mut acks = gateway.received.lock().unwrap().clone();
    acks.sort();
    let expected: Vec<String> = (1..=4).map(|n| format!(r#"{{"envelope_id":"env-{n}"}}"#)).collect();
    assert_eq!(acks, expected, "each frame acknowledged once");
}

/// The socket connections of one app share is opened through the owner's
/// while one of them is theirs: a private address nobody listed is not
/// called for an instance's alone, and once the owner's joins, both hear it.
#[tokio::test]
async fn a_shared_socket_is_opened_for_the_owner_when_one_of_its_connections_is_theirs() {
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let gateway = spawn_gateway().await;
    let (broker_base, broker) = spawn_broker(gateway.url.clone(), false, true).await;
    let rig = rig(&run_id, broker_base);
    let instances_id = uuid::Uuid::new_v4().to_string();
    broker.instances.lock().unwrap().push(instances_id.clone());
    let instances = Access::new(instances_id, "fakechat", None);
    let owners = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);

    let instances_token = format!("sig-instance-{run_id}");
    register_subscription(&rig, &instances_token, to_spec(ProviderEvents::new(&instances, "messages", Vec::new()))).await;
    let says = || rig.state.registry.get(&instances_token).map(|sig| sig.serving.lock().status.clone()).unwrap_or_default();
    wait_until(|| says().contains("private_hosts"), "the instance's subscription to say why").await;
    assert!(broker.mint_auth_seen.lock().unwrap().is_empty(), "its address was never asked for");

    let owners_token = format!("sig-owner-{run_id}");
    register_subscription(&rig, &owners_token, to_spec(ProviderEvents::new(&owners, "messages", Vec::new()))).await;
    let event = json!({ "payload": { "event": { "type": "message", "channel": "C1", "text": "hello" } } });
    gateway.downlink.send(event.to_string()).await.unwrap();
    wait_until(|| rig.doors.fired.lock().unwrap().len() >= 2, "both subscriptions to hear it").await;
    assert_eq!(gateway.opened.load(std::sync::atomic::Ordering::SeqCst), 1, "over one socket");
}

// One subscription whose worker does not answer holds up its own events
// and nothing else on the socket it shares: the frames behind its event
// are read, acknowledged and handed to the other subscription meanwhile.
// Its own events wait in order, a few of them here; one more than that
// goes to its trigger's queue in the database, so none is dropped.
weft_core::stress_test!(
    name: a_slow_subscription_holds_up_no_other_on_its_socket,
    runs: 3,
    worker_threads: 4,
    async fn body() {
        run_slow_subscription_scenario().await;
    }
);

async fn run_slow_subscription_scenario() {
    use weft_listener::event_queue::QUEUED_AT_MOST;
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let messages_token = format!("sig-messages-{run_id}");
    let clicks_token = format!("sig-clicks-{run_id}");
    let gateway = spawn_gateway().await;
    let (broker_base, broker) = spawn_broker(gateway.url.clone(), false, false).await;
    let rig = rig(&run_id, broker_base);
    let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
    for (token, topic) in [(&messages_token, "messages"), (&clicks_token, "clicks")] {
        register_subscription(&rig, token, to_spec(ProviderEvents::new(&access, topic, Vec::new()))).await;
    }
    let joined = |token: &str| rig.state.registry.get(token).is_some_and(|sig| sig.serving.lock().transport.is_some());
    wait_until(|| joined(&messages_token) && joined(&clicks_token), "both joining the socket").await;
    // The clicks' worker takes no event until let through.
    *rig.doors.held_back.lock().unwrap() = Some(clicks_token.clone());
    broker.mint_open.send(true).unwrap();

    let click = |n: usize| json!({ "kind": "click", "envelope_id": format!("click-{n}"), "payload": { "action": format!("a{n}") } }).to_string();
    let fired_for = |token: &str| -> Vec<Value> {
        rig.doors.fired.lock().unwrap().iter().filter(|f| f.token == *token).map(|f| f.payload.clone()).collect()
    };
    gateway.downlink.send(click(0)).await.unwrap();
    gateway
        .downlink
        .send(json!({ "envelope_id": "message-1", "payload": { "event": { "type": "message", "channel": "C1", "text": "behind the click" } } }).to_string())
        .await
        .unwrap();
    wait_until(|| fired_for(&messages_token).len() == 1, "the message behind a click nobody takes").await;
    wait_until(|| gateway.received.lock().unwrap().iter().any(|ack| ack.contains("message-1")), "its acknowledgement").await;
    wait_until(|| rig.doors.asked.lock().unwrap().len() == 2, "the click reaching its worker").await;
    assert!(fired_for(&clicks_token).is_empty(), "the click is still on its way to its worker");

    // One click is being handed over; the queue here keeps the next
    // QUEUED_AT_MOST, and the two after those go to the trigger's queue.
    let more = QUEUED_AT_MOST + 2;
    for n in 1..=more {
        gateway.downlink.send(click(n)).await.unwrap();
    }
    wait_until(|| broker.parked.lock().unwrap().len() == 2, "the two clicks past the queue, in their trigger's queue").await;
    {
        let parked = broker.parked.lock().unwrap();
        let actions: Vec<&Value> = parked.iter().map(|p| &p["fire"]["payload"]["action"]).collect();
        assert_eq!(actions, [&json!(format!("a{}", more - 1)), &json!(format!("a{more}"))]);
        assert!(parked.iter().all(|p| p["token"] == clicks_token.as_str()), "{parked:?}");
    }
    wait_until(|| gateway.received.lock().unwrap().len() == more + 2, "every frame acknowledged").await;

    *rig.doors.held_back.lock().unwrap() = None;
    wait_until(|| fired_for(&clicks_token).len() == QUEUED_AT_MOST + 1, "the clicks kept here, handed over").await;
    let in_order: Vec<Value> = (0..=QUEUED_AT_MOST).map(|n| json!({ "action": format!("a{n}") })).collect();
    assert_eq!(fired_for(&clicks_token), in_order, "in the order the socket read them");
    assert_eq!(gateway.opened.load(std::sync::atomic::Ordering::SeqCst), 1, "on the one socket all along");
}

/// One subscription to the fake provider's clicks, joined to its socket:
/// the pieces the queue scenarios below start from.
struct Clicks {
    token: String,
    gateway: FakeGateway,
    broker: FakeBroker,
    rig: Rig,
}

impl Clicks {
    async fn joined() -> Self {
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        let token = format!("sig-clicks-{run_id}");
        let gateway = spawn_gateway().await;
        let (broker_base, broker) = spawn_broker(gateway.url.clone(), false, true).await;
        let rig = rig(&run_id, broker_base);
        let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
        let spec = to_spec(ProviderEvents::new(&access, "clicks", Vec::new()));
        broker.rows.lock().unwrap().insert(token.clone(), subscription_row(&token, &spec));
        register_subscription(&rig, &token, spec).await;
        wait_until(|| rig.state.registry.get(&token).is_some_and(|sig| sig.serving.lock().transport.is_some()), "joining the socket").await;
        Self { token, gateway, broker, rig }
    }

    async fn click(&self, n: usize) {
        let frame = json!({ "kind": "click", "envelope_id": format!("click-{n}"), "payload": { "action": format!("a{n}") } });
        self.gateway.downlink.send(frame.to_string()).await.unwrap();
    }

    /// The clicks in the trigger's queue, by their action, in the order
    /// they were put there.
    fn parked(&self) -> Vec<Value> {
        self.broker.parked.lock().unwrap().iter().map(|p| p["fire"]["payload"]["action"].clone()).collect()
    }
}

// A holder that lets a signal go (it hands it over, or it stops) first has
// the events it read and still holds put in the trigger's queue, while it
// still claims the signal: the one being handed to a worker that does not
// answer, and the ones waiting behind it. They are there, in order, by the
// time the claim may be let go.
weft_core::stress_test!(
    name: a_holder_letting_a_signal_go_hands_on_what_it_read_first,
    runs: 3,
    worker_threads: 4,
    async fn body() {
        let clicks = Clicks::joined().await;
        // The worker takes no click, so the first stays on its way to it
        // and the next three wait in the queue here.
        *clicks.rig.doors.held_back.lock().unwrap() = Some(clicks.token.clone());
        for n in 0..4 {
            clicks.click(n).await;
        }
        // Frames are read one after another, so the acknowledgement of one
        // more (which nobody takes) says the four clicks are all in.
        let after = json!({ "envelope_id": "message-1", "payload": { "event": { "type": "message", "channel": "C1", "text": "after the clicks" } } });
        clicks.gateway.downlink.send(after.to_string()).await.unwrap();
        wait_until(|| clicks.gateway.received.lock().unwrap().iter().any(|ack| ack.contains("message-1")), "the frame after the clicks acknowledged").await;
        wait_until(|| clicks.rig.doors.asked.lock().unwrap().len() == 1, "the first click reaching its worker").await;
        assert!(clicks.parked().is_empty(), "nothing is in the trigger's queue yet");

        weft_listener::hold::stop_and_hand_on(&clicks.rig.state, std::slice::from_ref(&clicks.token)).await;
        assert_eq!(clicks.parked(), [json!("a0"), json!("a1"), json!("a2"), json!("a3")], "all four, in order, before the claim goes");
        let first = clicks.broker.parked.lock().unwrap()[0]["fire"]["fire_id"].clone();
        assert_eq!(first, json!(clicks.rig.doors.asked.lock().unwrap()[0]), "the one on its way to the worker is parked under the id it went there with, so it starts one run");
        assert!(clicks.rig.doors.fired.lock().unwrap().is_empty(), "none was taken by the worker");
        assert!(clicks.rig.state.registry.get(&clicks.token).is_none(), "and the signal runs here no more");
    }
);

// A process that holds every connection itself (a local install's) lets
// its holder go BEFORE its own stop begins: by the time `stopping` has
// begun, and its broker with it starts winding down, the events it read
// and still held are all in their trigger's queue.
weft_core::stress_test!(
    name: a_process_that_holds_everything_hands_on_before_its_stop_begins,
    runs: 3,
    worker_threads: 4,
    async fn body() {
        let clicks = Clicks::joined().await;
        let holder = weft_listener::hold::StopsLast::new();
        tokio::spawn(holder.hold(clicks.rig.state.clone()));
        *clicks.rig.doors.held_back.lock().unwrap() = Some(clicks.token.clone());
        for n in 0..4 {
            clicks.click(n).await;
        }
        let after = json!({ "envelope_id": "message-1", "payload": { "event": { "type": "message", "channel": "C1", "text": "after the clicks" } } });
        clicks.gateway.downlink.send(after.to_string()).await.unwrap();
        wait_until(|| clicks.gateway.received.lock().unwrap().iter().any(|ack| ack.contains("message-1")), "the frame after the clicks acknowledged").await;
        wait_until(|| clicks.rig.doors.asked.lock().unwrap().len() == 1, "the first click reaching its worker").await;

        // The process's stop, as the runtime builds it: told, then the
        // holder lets go, and only then does the stop begin.
        let stopping = weft_task_wire::stopping::Stopping::new();
        let told = Arc::new(tokio::sync::Notify::new());
        tokio::spawn({
            let (told, holder, stopping) = (told.clone(), holder.clone(), stopping.clone());
            async move {
                told.notified().await;
                holder.let_go(std::future::pending()).await;
                stopping.begin();
            }
        });
        assert!(!stopping.has_begun());
        told.notify_one();
        stopping.begun().await;
        assert_eq!(clicks.parked(), [json!("a0"), json!("a1"), json!("a2"), json!("a3")], "all four, in order, before the stop begins");
        assert!(clicks.rig.state.registry.get(&clicks.token).is_none(), "and the signal runs here no more");
    }
);

// An event that can be neither handed to its worker nor put in its
// trigger's queue is tried again, the same one, until one of the two
// takes it: the one behind it waits, and neither is dropped.
weft_core::stress_test!(
    name: an_event_nothing_takes_is_tried_again_until_it_is_taken,
    runs: 2,
    worker_threads: 4,
    async fn body() {
        use std::sync::atomic::Ordering::SeqCst;
        let clicks = Clicks::joined().await;
        clicks.rig.doors.failing.store(true, SeqCst);
        clicks.broker.park_down.store(true, SeqCst);
        clicks.click(0).await;
        clicks.click(1).await;
        wait_until(|| clicks.gateway.received.lock().unwrap().len() == 2, "both clicks acknowledged").await;
        wait_until(|| clicks.broker.park_asked.load(SeqCst) >= 1, "the first click refused by its trigger's queue").await;
        assert!(clicks.parked().is_empty());

        clicks.broker.park_down.store(false, SeqCst);
        wait_until(|| clicks.parked().len() == 2, "both clicks in their trigger's queue").await;
        assert_eq!(clicks.parked(), [json!("a0"), json!("a1")], "the first one first");
    }
);

// An event that finds its trigger's queue full is not taken, and its
// source was already told it arrived: it is given up on at once, and the
// events behind it go on their way.
weft_core::stress_test!(
    name: an_event_its_full_queue_refuses_holds_up_none_behind_it,
    runs: 2,
    worker_threads: 4,
    async fn body() {
        use std::sync::atomic::Ordering::SeqCst;
        let clicks = Clicks::joined().await;
        clicks.rig.doors.failing.store(true, SeqCst);
        clicks.broker.park_full.store(true, SeqCst);
        clicks.click(0).await;
        wait_until(|| clicks.broker.park_asked.load(SeqCst) == 1, "the first click refused by its trigger's full queue").await;
        clicks.broker.park_full.store(false, SeqCst);
        clicks.click(1).await;
        wait_until(|| !clicks.parked().is_empty(), "the click behind it in the trigger's queue").await;
        assert_eq!(clicks.parked(), [json!("a1")], "the refused one is not offered again");
    }
);

/// The project's worker, as the listener hands it events: records each
/// one, and, while `failing`, cannot be reached. It takes no event of
/// the signal `held_back` names until that is cleared.
#[derive(Default)]
struct FakeDoors {
    fired: Mutex<Vec<weft_core::door_fire::DoorFire>>,
    failing: std::sync::atomic::AtomicBool,
    held_back: Mutex<Option<String>>,
    /// The id of each event it was handed, taken or not.
    asked: Mutex<Vec<uuid::Uuid>>,
}

#[async_trait::async_trait]
impl weft_listener::fire_sink::WorkerDoors for FakeDoors {
    async fn fire(&self, _: uuid::Uuid, address: &str, fire: &weft_core::door_fire::DoorFire) -> anyhow::Result<weft_core::door_fire::Fired> {
        if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
            anyhow::bail!("no worker answers at {address}");
        }
        self.asked.lock().unwrap().push(fire.fire_id);
        while self.held_back.lock().unwrap().as_deref() == Some(fire.token.as_str()) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        self.fired.lock().unwrap().push(fire.clone());
        Ok(weft_core::door_fire::Fired::Started { run_id: weft_core::door_fire::run_of_fire(fire.fire_id) })
    }
}

/// A fake broker for a subscription pushed to the install: the
/// listener-resolve route answering a webhook-only topic, and the
/// subscription check answering what `check` says, recording each check.
async fn spawn_webhook_broker(check: Result<(), &'static str>) -> (String, Arc<Mutex<Vec<Value>>>) {
    use axum::response::IntoResponse;
    use axum::routing::post;
    let checked: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let seen = checked.clone();
    let app = axum::Router::new()
        .route(
            "/v1/access/listener-resolve",
            post(|| async {
                axum::Json(json!({
                    "values": { "token": "tok-api" },
                    "auth": [],
                    "recipe_values": {},
                    "events": {
                        "messages": {
                            "fields": { "text": "text" },
                            "account": { "value": "team", "path": "team_id" },
                            "webhook": {
                                "verify": { "kind": "token_echo" },
                                "routeBy": "subscription",
                                "idPath": "header:X-Chan-Id",
                                "tokenPath": "header:X-Chan-Token",
                                "subscribe": {
                                    "subscribe": {
                                        "url": "https://provider.test/watch",
                                        "method": "POST",
                                        "body": { "address": "{receiverUrl}" },
                                        "auth": []
                                    }
                                }
                            }
                        }
                    }
                }))
            }),
        )
        .route(
            "/v1/access/subscription/check",
            post(move |axum::Json(req): axum::Json<Value>| {
                let seen = seen.clone();
                async move {
                    seen.lock().unwrap().push(req);
                    match check {
                        Ok(()) => (axum::http::StatusCode::OK, axum::Json(Value::Null)).into_response(),
                        Err(why) => (axum::http::StatusCode::BAD_REQUEST, why.to_string()).into_response(),
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, weft_broker_client::line::server::with_line(app)).await.unwrap() });
    (base, checked)
}

/// Whether a subscription pushed to the install could come up is asked
/// of the broker, subscribing nothing: its refusal (no address the
/// internet reaches) is what the check answers, naming the fix; a broker
/// that says it could lets it through.
#[tokio::test]
async fn a_pushed_subscription_is_checked_with_the_broker_before_it_comes_up() {
    for (check, refused) in [(Err("this trigger needs 'fakechat' to deliver events TO your weft"), true), (Ok(()), false)] {
        let (base, checked) = spawn_webhook_broker(check).await;
        let rig = rig(&uuid::Uuid::new_v4().simple().to_string(), base);
        let access = Access::new(uuid::Uuid::new_v4().to_string(), "fakechat", None);
        let spec = to_spec(ProviderEvents::new(&access, "messages", Vec::new()));
        let identity = weft_listener::kinds::SignalIdentity {
            token: "sig-1".into(),
            tenant_id: "tenant-a".into(),
            node_id: "inbox".into(),
            is_resume: false,
            run_id: None,
            spec,
        };
        let answer = weft_listener::kinds::check_signal(&rig.state, identity, None, 1_000).await;
        match refused {
            true => {
                let why = format!("{:#}", answer.expect_err("refused"));
                assert!(why.contains("to deliver events TO your weft"), "{why}");
            }
            false => answer.expect("it could come up"),
        }
        let checked = checked.lock().unwrap();
        assert_eq!(checked.len(), 1, "one check, and no subscribe");
        assert_eq!((checked[0]["topic"].as_str(), checked[0]["signal_token"].as_str()), (Some("messages"), Some("sig-1")));
    }
}
