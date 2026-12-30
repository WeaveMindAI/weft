//! Layer-3 contract test for the event-stream serving side: the real
//! listener code (bring-up, the held connection, the fire path) against
//! an in-process event-stream source that records what each connection
//! asked for, a fake broker and a fake worker door.

use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use weft_core::signal::{to_spec, SseSubscribe};
use weft_listener::kinds::bring_up;
use weft_listener::{ListenerConfig, ListenerState};

/// The task store: an entry's event never becomes a task.
struct FakeTasks;

#[async_trait::async_trait]
impl weft_task_wire::TaskStoreClient for FakeTasks {
    async fn enqueue_dedup(&self, _: weft_task_wire::tasks::NewTask) -> anyhow::Result<weft_task_wire::tasks::DedupOutcome> {
        unreachable!("an entry's event never becomes a task")
    }
    async fn wait_for_terminal(&self, _: uuid::Uuid, _: std::time::Duration) -> anyhow::Result<weft_task_wire::tasks::TaskOutcome> {
        unreachable!("not used by the serving side")
    }
}

/// The project's worker, as the listener hands it events.
#[derive(Default)]
struct FakeDoors {
    /// The events taken.
    fired: Mutex<Vec<weft_core::door_fire::DoorFire>>,
    /// Set: an event carrying this has to wait, and its trigger's queue
    /// is full.
    no_room_for: Mutex<Option<Value>>,
    /// How many events were told their trigger's queue is full. A test
    /// that makes room waits for this: the task says it waits for room
    /// from the moment it offers, before the worker answered.
    refused: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl weft_listener::fire_sink::WorkerDoors for FakeDoors {
    async fn fire(&self, _: uuid::Uuid, _: &str, fire: &weft_core::door_fire::DoorFire) -> anyhow::Result<weft_core::door_fire::Fired> {
        if self.no_room_for.lock().unwrap().as_ref() == Some(&fire.payload) {
            self.refused.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Ok(weft_core::door_fire::Fired::QueueFull { reason: "its trigger is parked".into() });
        }
        self.fired.lock().unwrap().push(fire.clone());
        Ok(weft_core::door_fire::Fired::Started { run_id: weft_core::door_fire::run_of_fire(fire.fire_id) })
    }
}

/// The fake broker: every signal's worker answers at one address.
async fn spawn_broker() -> String {
    use axum::routing::post;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route(
        "/v1/signal/fire_target",
        post(|| async { axum::Json(json!({ "project_id": uuid::Uuid::nil(), "is_resume": false, "address": "http://worker.test" })) }),
    );
    tokio::spawn(async move { axum::serve(listener, weft_broker_client::line::server::with_line(app)).await.unwrap() });
    format!("http://{addr}")
}

/// An event-stream source that numbers its events. Its first connection
/// sends events 5 and 6 and drops. Every later one sends 6 again (more
/// than it was asked for) and then 7, and stays open. `asked` is the
/// `Last-Event-ID` each connection came with.
async fn spawn_source(asked: Arc<Mutex<Vec<Option<String>>>>) -> String {
    use axum::routing::get;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route(
        "/events",
        get(move |headers: axum::http::HeaderMap| {
            let asked = asked.clone();
            async move {
                let from = headers.get("last-event-id").map(|id| id.to_str().unwrap().to_string());
                let first = {
                    let mut asked = asked.lock().unwrap();
                    asked.push(from);
                    asked.len() == 1
                };
                let sent = match first {
                    true => "id: 5\ndata: \"a\"\n\nid: 6\ndata: \"b\"\n\n",
                    false => "id: 6\ndata: \"b\"\n\nid: 7\ndata: \"c\"\n\n",
                };
                let events = futures::stream::once(async move { Ok::<_, std::convert::Infallible>(sent) });
                let body = match first {
                    true => axum::body::Body::from_stream(events),
                    false => axum::body::Body::from_stream(futures::StreamExt::chain(events, futures::stream::pending())),
                };
                ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], body)
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}/events")
}

async fn wait_until(mut check: impl FnMut() -> bool, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !check() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A stream that drops is opened again asking from the last event handed
/// on (`Last-Event-ID`), and an event the source sends a second time is
/// the same event (the same fire id), so the run it started is born once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_stream_is_picked_up_from_the_last_event_handed_on() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let url = spawn_source(asked.clone()).await;
    let doors = Arc::new(FakeDoors::default());
    let state = listener_state(doors.clone()).await;
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    bring_up(&state, serde_json::from_value(row_of(&token, url)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("the stream comes up");

    wait_until(|| doors.fired.lock().unwrap().len() == 4, "the four events handed on").await;
    assert_eq!(*asked.lock().unwrap(), vec![None, Some("6".to_string())], "the second connection asks from the last event handed on");
    let fired = doors.fired.lock().unwrap();
    let payloads: Vec<Value> = fired.iter().map(|f| f.payload.clone()).collect();
    assert_eq!(payloads, vec![json!("a"), json!("b"), json!("b"), json!("c")]);
    assert_eq!(fired[1].fire_id, fired[2].fire_id, "the event sent again is the same event");
    assert_ne!(fired[0].fire_id, fired[1].fire_id);
    assert_ne!(fired[2].fire_id, fired[3].fire_id);
}

/// A source that keeps its events: the first connection sends 5 and 6 and
/// stays open, then 7 once `more` is told; a connection that asks from 5
/// is sent 6 and 7.
async fn spawn_keeping_source(asked: Arc<Mutex<Vec<Option<String>>>>, more: Arc<tokio::sync::Notify>) -> String {
    use axum::routing::get;
    use futures::StreamExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route(
        "/events",
        get(move |headers: axum::http::HeaderMap| {
            let (asked, more) = (asked.clone(), more.clone());
            async move {
                let from = headers.get("last-event-id").map(|id| id.to_str().unwrap().to_string());
                asked.lock().unwrap().push(from.clone());
                let ok = Ok::<_, std::convert::Infallible>;
                let body = match from.as_deref() {
                    Some("5") => futures::stream::once(async move { ok("id: 6\ndata: \"b\"\n\nid: 7\ndata: \"c\"\n\n") }).boxed(),
                    _ => futures::stream::once(async move { ok("id: 5\ndata: \"a\"\n\nid: 6\ndata: \"b\"\n\n") })
                        .chain(futures::stream::once(async move {
                            more.notified().await;
                            ok("id: 7\ndata: \"c\"\n\n")
                        }))
                        .boxed(),
                };
                ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], axum::body::Body::from_stream(body.chain(futures::stream::pending())))
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}/events")
}

/// An event that has to wait while its trigger's queue is full is not
/// taken, and the id the stream is asked from stays at the event before
/// it: when the source sends its next event, the stream is opened again
/// from there, and the event that found no room comes back ahead of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_with_no_room_is_asked_for_again_at_the_sources_next_event() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let more = Arc::new(tokio::sync::Notify::new());
    let url = spawn_keeping_source(asked.clone(), more.clone()).await;
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_for.lock().unwrap() = Some(json!("b"));
    let state = listener_state(doors.clone()).await;
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    bring_up(&state, serde_json::from_value(row_of(&token, url)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("the stream comes up");
    let payloads = || doors.fired.lock().unwrap().iter().map(|f| f.payload.clone()).collect::<Vec<Value>>();

    wait_until(|| payloads() == [json!("a")], "the first event").await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(asked.lock().unwrap().len(), 1, "nothing asks again while the source is quiet");

    *doors.no_room_for.lock().unwrap() = None;
    more.notify_one();
    wait_until(|| payloads().len() == 3, "the event that found no room, then the next").await;
    assert_eq!(payloads(), [json!("a"), json!("b"), json!("c")], "in the order the source sent them");
    assert_eq!(*asked.lock().unwrap(), vec![None, Some("5".to_string())], "asked again from the event before the one not taken");
}

/// An event that found no room is asked for again as soon as the task is
/// told its trigger's queue has room: the stream is opened again from the
/// event before it, while the source is quiet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_with_no_room_is_asked_for_again_once_there_is_room() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let more = Arc::new(tokio::sync::Notify::new());
    let url = spawn_keeping_source(asked.clone(), more.clone()).await;
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_for.lock().unwrap() = Some(json!("b"));
    let state = listener_state(doors.clone()).await;
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    bring_up(&state, serde_json::from_value(row_of(&token, url)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("the stream comes up");
    let payloads = || doors.fired.lock().unwrap().iter().map(|f| f.payload.clone()).collect::<Vec<Value>>();
    wait_until(|| payloads() == [json!("a")], "the first event").await;
    let room = state.registry.get(&token).expect("held here").room.clone();
    wait_until(|| doors.refused.load(std::sync::atomic::Ordering::SeqCst) >= 1, "the next event finds no room").await;
    assert!(room.waits(), "the task says its source waits for room");

    *doors.no_room_for.lock().unwrap() = None;
    room.make();
    wait_until(|| payloads().len() >= 2, "the event that found no room").await;
    assert_eq!(payloads()[..2], [json!("a"), json!("b")]);
    assert_eq!(*asked.lock().unwrap(), vec![None, Some("5".to_string())], "asked again from the event before it, the source having sent nothing new");
}

/// With two events waiting behind a full queue, the stream is opened
/// again once, for the event the source had not sent before. The second
/// one coming back on that connection is no news: nothing is opened for
/// it, so a queue that stays full costs nothing while the source is quiet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_sent_again_behind_a_full_queue_open_nothing() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let more = Arc::new(tokio::sync::Notify::new());
    let url = spawn_keeping_source(asked.clone(), more.clone()).await;
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_for.lock().unwrap() = Some(json!("b"));
    let state = listener_state(doors.clone()).await;
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    bring_up(&state, serde_json::from_value(row_of(&token, url)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("the stream comes up");
    let payloads = || doors.fired.lock().unwrap().iter().map(|f| f.payload.clone()).collect::<Vec<Value>>();
    wait_until(|| payloads() == [json!("a")], "the first event").await;

    more.notify_one();
    // While it is closed, the node says why weft closed it, never that
    // the stream dropped.
    let status = || state.registry.get(&token).map(|s| s.serving.lock().status.clone()).unwrap_or_default();
    wait_until(|| status().contains("reconnecting"), "the reason shown").await;
    assert!(status().contains("to ask for an event its trigger's queue had no room for") && !status().contains("the stream dropped"), "{}", status());
    wait_until(|| asked.lock().unwrap().len() == 2, "opened again for the new event").await;
    // Past the wait before a third connection (2 seconds after the second).
    tokio::time::sleep(std::time::Duration::from_millis(3500)).await;
    assert_eq!(*asked.lock().unwrap(), vec![None, Some("5".to_string())], "the event sent again opened nothing");
    assert_eq!(payloads(), [json!("a")], "and nothing passed the event that found no room");
}

/// A source that keeps no events: whatever a connection asks from, it is
/// sent only what is new. The first connection sends 5 and 6, then 7 once
/// `more` is told. The second sends 8, then 9 and 10 once `more` is told
/// again.
async fn spawn_forgetful_source(asked: Arc<Mutex<Vec<Option<String>>>>, more: Arc<tokio::sync::Notify>) -> String {
    use axum::routing::get;
    use futures::StreamExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route(
        "/events",
        get(move |headers: axum::http::HeaderMap| {
            let (asked, more) = (asked.clone(), more.clone());
            async move {
                let first = {
                    let mut asked = asked.lock().unwrap();
                    asked.push(headers.get("last-event-id").map(|id| id.to_str().unwrap().to_string()));
                    asked.len() == 1
                };
                let ok = Ok::<_, std::convert::Infallible>;
                let (now, later) = match first {
                    true => ("id: 5\ndata: \"a\"\n\nid: 6\ndata: \"b\"\n\n", "id: 7\ndata: \"c\"\n\n"),
                    false => ("id: 8\ndata: \"d\"\n\n", "id: 9\ndata: \"b\"\n\nid: 10\ndata: \"e\"\n\n"),
                };
                let body = futures::stream::once(async move { ok(now) }).chain(futures::stream::once(async move {
                    more.notified().await;
                    ok(later)
                }));
                ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], axum::body::Body::from_stream(body.chain(futures::stream::pending())))
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}/events")
}

/// A source that keeps no events is asked again once. When the event that
/// found no room does not come back, the stream stays open from then on:
/// the next event that finds no room is lost alone, the one behind it is
/// handed on, and nothing is opened again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_that_keeps_no_events_is_asked_again_only_once() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let more = Arc::new(tokio::sync::Notify::new());
    let url = spawn_forgetful_source(asked.clone(), more.clone()).await;
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_for.lock().unwrap() = Some(json!("b"));
    let state = listener_state(doors.clone()).await;
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    bring_up(&state, serde_json::from_value(row_of(&token, url)).unwrap(), weft_core::signal::listener_protocol::StartMode::Restore)
        .await
        .expect("the stream comes up");
    let payloads = || doors.fired.lock().unwrap().iter().map(|f| f.payload.clone()).collect::<Vec<Value>>();
    wait_until(|| payloads() == [json!("a")], "the first event").await;

    // Event 7 arrives behind the refused 6: the stream is opened again
    // from 5, and the source answers with 8.
    more.notify_one();
    wait_until(|| payloads() == [json!("a"), json!("d")], "the event of the second connection").await;
    assert_eq!(*asked.lock().unwrap(), vec![None, Some("5".to_string())]);

    // Event 9 finds no room: it is lost, and 10 behind it is handed on
    // over the same connection.
    more.notify_one();
    wait_until(|| payloads() == [json!("a"), json!("d"), json!("e")], "the event behind the one that found no room").await;
    assert_eq!(asked.lock().unwrap().len(), 2, "nothing was opened again");
}

async fn listener_state(doors: Arc<FakeDoors>) -> ListenerState {
    ListenerState::new(
        ListenerConfig { replica: "test-listener".into(), holds_here: true, holders: weft_listener::Holders::OnThisMachine },
        Arc::new(FakeTasks),
        weft_broker_client::BrokerLink::new(
            spawn_broker().await,
            weft_broker_client::TokenSource::role(
                Arc::new(weft_process::FixedToken("test-token".into())),
                "test-listener".to_string(),
                weft_process::CoreRole::Listener,
            ),
        ),
        Arc::new(weft_platform_traits::FakeAlarm::new()),
        doors,
        weft_listener::HolderPlatform {
            news: Arc::new(weft_platform_traits::FakeHolderNews::default()),
            liveness: Arc::new(weft_platform_traits::OneProcessHolds),
        },
    )
}

fn row_of(token: &str, url: String) -> Value {
    let opened = weft_core::outside::HostEntry::written_private(&url).expect("the test's own server");
    let mut spec = to_spec(SseSubscribe { url, event_name: String::new(), filters: Vec::new() });
    // The program writes the server's address, so its build opens it.
    spec.private_hosts = vec![opened.to_string()];
    json!({
        "token": token, "tenant_id": "tenant-a", "for_instance": null, "node_id": "events",
        "spec_json": serde_json::to_string(&spec).unwrap(), "is_resume": false, "run_id": null,
        "surface_kind": "internal", "mount_path": null, "mount_methods": [], "auth_kind": "none",
        "auth_config": null, "kind_state": {}, "kind_state_seq": 1, "holds": true, "serving": null
    })
}
