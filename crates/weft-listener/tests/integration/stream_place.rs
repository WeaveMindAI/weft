//! Layer-3 contract tests for a stream that numbers its items
//! (`StreamListen::place`): the real listener code (bring-up, the stream
//! engine, the place kept on the signal's row, the fire path) against an
//! in-process line-protocol source that numbers what it holds, a fake
//! broker keeping the signal's row, and a fake worker door.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use weft_core::signal::listener_protocol::StartMode;
use weft_core::signal::{to_spec, Framing, ScriptStep, SocketFrame, StreamListen, StreamPlace};
use weft_listener::kinds::{bring_up, stop_here};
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
    /// Set: an item numbered this or more has to wait, and its trigger's
    /// queue is full.
    no_room_from: Mutex<Option<u64>>,
    /// How many events were told their trigger's queue is full. A test
    /// that makes room waits for this: the task says it waits for room
    /// from the moment it offers, before the worker answered.
    refused: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl weft_listener::fire_sink::WorkerDoors for FakeDoors {
    async fn fire(&self, _: uuid::Uuid, _: &str, fire: &weft_core::door_fire::DoorFire) -> anyhow::Result<weft_core::door_fire::Fired> {
        if self.no_room_from.lock().unwrap().is_some_and(|from| fire.payload["number"].as_u64().unwrap() >= from) {
            self.refused.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Ok(weft_core::door_fire::Fired::QueueFull { reason: "its trigger is parked".into() });
        }
        self.fired.lock().unwrap().push(fire.clone());
        Ok(weft_core::door_fire::Fired::Started { run_id: weft_core::door_fire::run_of_fire(fire.fire_id) })
    }
}

impl FakeDoors {
    fn numbers(&self) -> Vec<u64> {
        self.fired.lock().unwrap().iter().map(|f| f.payload["number"].as_u64().unwrap()).collect()
    }
}

type Rows = Arc<Mutex<HashMap<String, Value>>>;

/// Why each signal given up on was, as the broker was told.
type GivenUp = Arc<Mutex<HashMap<String, String>>>;

/// Every "this trigger may have missed something" the broker was told, by
/// any test's listener: the token and why.
static MISSED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// What the broker was told `token`'s trigger may have missed, in order.
fn missed(token: &str) -> Vec<String> {
    MISSED.lock().unwrap().iter().filter(|(of, _)| of == token).map(|(_, why)| why.clone()).collect()
}

/// The fake broker: every signal's worker answers at one address, and the
/// rows are read and written as the broker's would be (a write lands only
/// from the version the row is at). A signal given up on is kept in
/// `given_up` with why.
async fn spawn_broker(rows: Rows, given_up: GivenUp) -> String {
    spawn_broker_writing(rows, given_up, PlaceWrites::all_through()).await
}

/// The writes of a signal's place the broker is asked for: a test counts
/// them and decides when each goes through.
struct PlaceWrites {
    asked: std::sync::atomic::AtomicUsize,
    through: tokio::sync::Semaphore,
}

impl PlaceWrites {
    fn all_through() -> Arc<Self> {
        Arc::new(Self { asked: Default::default(), through: tokio::sync::Semaphore::new(tokio::sync::Semaphore::MAX_PERMITS) })
    }

    fn held() -> Arc<Self> {
        Arc::new(Self { asked: Default::default(), through: tokio::sync::Semaphore::new(0) })
    }
}

/// [`spawn_broker`], a place written only as `writes` lets it through.
async fn spawn_broker_writing(rows: Rows, given_up: GivenUp, writes: Arc<PlaceWrites>) -> String {
    use axum::routing::post;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let held = rows.clone();
    let app = axum::Router::new()
        .route(
            "/v1/signal/fire_target",
            post(|| async { axum::Json(json!({ "project_id": uuid::Uuid::nil(), "is_resume": false, "address": "http://worker.test" })) }),
        )
        .route(
            "/v1/signal/get_held",
            post(move |axum::Json(req): axum::Json<Value>| {
                let rows = held.clone();
                async move { axum::Json(json!({ "row": rows.lock().unwrap().get(req["token"].as_str().unwrap()).cloned() })) }
            }),
        )
        .route(
            "/v1/signal/write_kind_state",
            post(move |axum::Json(req): axum::Json<Value>| {
                let rows = rows.clone();
                let writes = writes.clone();
                async move {
                    writes.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    writes.through.acquire().await.unwrap().forget();
                    let mut all = rows.lock().unwrap();
                    let Some(row) = all.get_mut(req["token"].as_str().unwrap()) else {
                        return axum::Json(json!({ "written": false }));
                    };
                    let at = row["kind_state_seq"].as_i64().unwrap();
                    let written = req["from_seq"].as_i64().unwrap() == at;
                    if written {
                        row["kind_state"] = req["kind_state"].clone();
                        row["kind_state_seq"] = json!(at + 1);
                    }
                    axum::Json(json!({ "written": written }))
                }
            }),
        )
        .route(
            "/v1/signal/missed",
            post(|axum::Json(req): axum::Json<Value>| async move {
                MISSED.lock().unwrap().push((req["token"].as_str().unwrap().to_string(), req["why"].as_str().unwrap().to_string()));
                axum::Json(json!({}))
            }),
        )
        .route(
            "/v1/signal/give_up",
            post(move |axum::Json(req): axum::Json<Value>| {
                let given_up = given_up.clone();
                async move {
                    given_up.lock().unwrap().insert(req["token"].as_str().unwrap().to_string(), req["reason"].as_str().unwrap().to_string());
                    axum::Json(json!({}))
                }
            }),
        );
    tokio::spawn(async move { axum::serve(listener, weft_broker_client::line::server::with_line(app)).await.unwrap() });
    format!("http://{addr}")
}

/// What the source holds: the numbering its items' numbers belong to,
/// and the numbers.
struct Held {
    numbering: String,
    items: Vec<u64>,
    /// The source refuses to list its items.
    refuses: bool,
}

/// A line-protocol source that numbers its items, speaking just enough
/// of a mailbox's dialogue: it says its numbering and next number when
/// the box is opened, lists the items from a number on when asked (and,
/// like a mailbox, its newest one when there is none from there on), and
/// announces an arrival on the held connection when the test adds one.
struct Source {
    address: String,
    held: Arc<Mutex<Held>>,
    /// Lines pushed down the held connection; `drop` closes it instead.
    downlink: tokio::sync::broadcast::Sender<String>,
    connections: Arc<Mutex<usize>>,
}

impl Source {
    /// An item arrives, announced on the held connection.
    fn arrives(&self, number: u64) {
        self.held.lock().unwrap().items.push(number);
        let _ = self.downlink.send("* 1 EXISTS".into());
    }
}

async fn spawn_source(numbering: &str, items: &[u64]) -> Source {
    let held = Arc::new(Mutex::new(Held { numbering: numbering.into(), items: items.to_vec(), refuses: false }));
    let (downlink, _) = tokio::sync::broadcast::channel::<String>(16);
    let connections = Arc::new(Mutex::new(0usize));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (served, lines_down, counted) = (held.clone(), downlink.clone(), connections.clone());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            *counted.lock().unwrap() += 1;
            let (read_half, mut write) = stream.into_split();
            let mut lines = BufReader::new(read_half).lines();
            let held = served.clone();
            let mut down = lines_down.subscribe();
            tokio::spawn(async move {
                if write.write_all(b"* OK ready\r\n").await.is_err() {
                    return;
                }
                loop {
                    let answer: Vec<String> = tokio::select! {
                        pushed = down.recv() => match pushed.as_deref() {
                            Ok("drop") | Err(_) => break,
                            Ok(line) => vec![line.to_string()],
                        },
                        line = lines.next_line() => {
                            let Ok(Some(line)) = line else { break };
                            let held = held.lock().unwrap();
                            if line == "a2 SELECT INBOX" {
                                let next = held.items.iter().max().map_or(1, |n| n + 1);
                                vec![format!("* OK [UIDVALIDITY {}]", held.numbering), format!("* OK [UIDNEXT {next}]"), "a2 OK".into()]
                            } else if line.ends_with(" IDLE") {
                                vec!["+ idling".into()]
                            } else if line == "DONE" {
                                vec!["a3 OK IDLE done".into()]
                            } else if line.starts_with("a4 UID FETCH ") && held.refuses {
                                vec!["a4 NO the box is busy".into()]
                            } else if let Some(from) = line.strip_prefix("a4 UID FETCH ").and_then(|rest| rest.strip_suffix(":* (UID)")) {
                                let from: u64 = from.parse().unwrap();
                                let mut listed: Vec<u64> = held.items.iter().copied().filter(|n| *n >= from).collect();
                                if listed.is_empty() {
                                    listed.extend(held.items.iter().max());
                                }
                                listed.iter().map(|n| format!("* 1 FETCH (UID {n})")).chain(["a4 OK".to_string()]).collect()
                            } else {
                                Vec::new()
                            }
                        }
                    };
                    for line in answer {
                        if write.write_all(format!("{line}\r\n").as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    Source { address, held, downlink, connections }
}

/// The trigger's stream on `address`: open the box, hold an IDLE, and
/// keep its place by the box's numbering.
fn numbered_stream(address: &str) -> StreamListen {
    let text = |body: &str| SocketFrame::Text { body: body.into() };
    let mut kind = StreamListen::new(address, Framing::Delimiter { bytes: "\r\n".into() }, r"^\* \d+ EXISTS")
        .step(text("a2 SELECT INBOX\r\n"), "^a2 OK")
        .step(text("a3 IDLE\r\n"), r"^\+")
        .keeping_place(StreamPlace {
            numbering: r"\[UIDVALIDITY (\d+)\]".into(),
            next: r"\[UIDNEXT (\d+)\]".into(),
            ask: vec![
                ScriptStep { send: text("DONE\r\n"), until: r"^a\d+ OK IDLE".into() },
                ScriptStep { send: text("a4 UID FETCH {from}:* (UID)\r\n"), until: "^a4 OK".into() },
                ScriptStep { send: text("a9 IDLE\r\n"), until: r"^\+".into() },
            ],
            ask_fails: Some(r"^a\d+ (NO|BAD)".into()),
            item: r"^\* \d+ FETCH \(UID (\d+)\)".into(),
        });
    kind.tls = false;
    kind
}

fn row_of(token: &str, kind: &StreamListen, kind_state: Value, seq: i64) -> Value {
    let mut spec = to_spec(kind.clone());
    // The program writes the peer's address, so its build opens it.
    spec.private_hosts = vec![kind.address.clone()];
    json!({
        "token": token, "tenant_id": "tenant-a", "for_instance": null, "node_id": "mail",
        "spec_json": serde_json::to_string(&spec).unwrap(), "is_resume": false, "run_id": null,
        "surface_kind": "internal", "mount_path": null, "mount_methods": [], "auth_kind": "none",
        "auth_config": null, "kind_state": kind_state, "kind_state_seq": seq, "holds": true, "serving": null, "generation": 1
    })
}

fn listener_state(broker_base: String, doors: Arc<FakeDoors>) -> ListenerState {
    let replica = format!("test-listener-{}", uuid::Uuid::new_v4().simple());
    ListenerState::new(
        ListenerConfig { replica: replica.clone(), holds_here: true, holders: weft_listener::Holders::OnThisMachine },
        Arc::new(FakeTasks),
        weft_broker_client::BrokerLink::new(
            broker_base,
            weft_broker_client::TokenSource::role(
                Arc::new(weft_process::FixedToken("test-token".into())),
                replica,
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

async fn wait_until(mut check: impl FnMut() -> bool, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !check() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A trigger's first connection only records where the stream stands.
/// From then on each new item fires once, by its number; what arrived
/// while the connection was down fires when it is back; and a task that
/// starts again from an older row offers the items after it again as the
/// same events (the same fire ids).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_numbered_stream_fires_once_per_item_from_where_it_stood() {
    let source = spawn_source("7", &[1, 2, 3]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let state = listener_state(spawn_broker(rows.clone(), GivenUp::default()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({}), 1));
    let row = || rows.lock().unwrap()[&token].clone();
    let up = |mode| {
        let (state, row) = (&state, row());
        async move { bring_up(state, serde_json::from_value(row).unwrap(), mode).await.expect("the stream comes up") }
    };

    up(StartMode::New).await;
    wait_until(|| row()["kind_state_seq"] == 2, "the place written at the first connection").await;
    assert_eq!(row()["kind_state"], json!({ "numbering": "7", "last": 3 }), "from now on: what was there fires nothing");
    assert!(doors.numbers().is_empty());

    source.arrives(4);
    source.arrives(5);
    wait_until(|| doors.numbers() == [4, 5], "the two arrivals").await;
    wait_until(|| row()["kind_state"]["last"] == 5, "the place after them").await;
    assert_eq!(doors.fired.lock().unwrap()[0].payload, json!({ "numbering": "7", "number": 4 }));
    let after_five = row();

    // The connection drops, and an item arrives while it is down.
    let _ = source.downlink.send("drop".into());
    source.held.lock().unwrap().items.push(6);
    wait_until(|| doors.numbers() == [4, 5, 6], "the item that arrived while the connection was down").await;
    wait_until(|| row()["kind_state"]["last"] == 6, "the place after it").await;
    assert!(*source.connections.lock().unwrap() >= 2, "it connected again");

    // The task starts again from the row as it was before item 6 was
    // written down.
    stop_here(&state, &token);
    rows.lock().unwrap().insert(token.clone(), after_five);
    up(StartMode::Restore).await;
    wait_until(|| doors.numbers() == [4, 5, 6, 6], "item 6 offered again").await;
    let fired = doors.fired.lock().unwrap();
    assert_eq!(fired[2].fire_id, fired[3].fire_id, "the same item is the same event");
    assert_ne!(fired[1].fire_id, fired[2].fire_id);
}

/// A source that numbers its items afresh never stops the trigger: it
/// goes on from the items that arrive from then, hands on none of the
/// ones whose numbers mean something else now, and says what it may have
/// missed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_numbered_afresh_goes_on_from_now_and_says_what_it_may_have_missed() {
    let source = spawn_source("8", &[1, 2, 3, 4, 5]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let given_up = GivenUp::default();
    let state = listener_state(spawn_broker(rows.clone(), given_up.clone()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 3 }), 4));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| row()["kind_state"] == json!({ "numbering": "8", "last": 5 }), "the place under the new numbering, at where the stream stands").await;
    let said = missed(&token);
    assert_eq!(said.len(), 1, "said once: {said:?}");
    assert!(said[0].contains("numbers its items afresh") && said[0].contains("its numbering was '7' and is now '8'"), "{said:?}");
    assert!(said[0].contains("since item 3 of the old numbering"), "{said:?}");
    source.arrives(6);
    wait_until(|| doors.numbers() == [6], "the item that arrived after").await;
    assert!(given_up.lock().unwrap().get(&token).is_none(), "the trigger is not given up on");
    assert!(state.registry.get(&token).is_some(), "it still runs");

    // A source that numbers afresh at every connection says so at every
    // connection, and goes on each time.
    source.held.lock().unwrap().numbering = "9".into();
    let _ = source.downlink.send("drop".into());
    wait_until(|| row()["kind_state"]["numbering"] == "9", "the place under the newer numbering").await;
    assert_eq!(missed(&token).len(), 2, "{:?}", missed(&token));
    source.arrives(7);
    wait_until(|| doors.numbers() == [6, 7], "and the item after that").await;
}

/// A kept place that cannot be read never stops the trigger either: it
/// goes on from where the stream stands, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_place_that_cannot_be_read_goes_on_from_now_and_says_so() {
    let source = spawn_source("8", &[1, 2, 3]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let given_up = GivenUp::default();
    let state = listener_state(spawn_broker(rows.clone(), given_up.clone()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "last": "x" }), 5));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| row()["kind_state"] == json!({ "numbering": "8", "last": 3 }), "a place that reads").await;
    let said = missed(&token);
    assert!(said.len() == 1 && said[0].contains("cannot be read") && said[0].contains("goes on from what arrives from now"), "{said:?}");
    source.arrives(4);
    wait_until(|| doors.numbers() == [4], "only what arrived after").await;
    assert!(given_up.lock().unwrap().get(&token).is_none(), "the trigger is not given up on");
}

/// A source that refuses the ask for what came since the last item is
/// not read as "nothing new": the connection is dropped, the place stays,
/// and the next connection asks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_ask_reconnects_and_asks_again() {
    let source = spawn_source("7", &[1, 2, 3, 4, 5]).await;
    source.held.lock().unwrap().refuses = true;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let state = listener_state(spawn_broker(rows.clone(), GivenUp::default()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 3 }), 4));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| *source.connections.lock().unwrap() >= 2, "a second connection after the refused ask").await;
    assert!(doors.numbers().is_empty());
    assert_eq!(row()["kind_state"], json!({ "numbering": "7", "last": 3 }), "the place stays where it was");
    source.held.lock().unwrap().refuses = false;
    wait_until(|| doors.numbers() == [4, 5], "the items, once the source lists them").await;
}

/// A long burst is handed on in lots of ten, and the place is written
/// after each: a stop in the middle offers at most the lot under way
/// again, never the whole burst.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_burst_writes_its_place_lot_by_lot() {
    let burst: Vec<u64> = (1..=25).collect();
    let source = spawn_source("7", &burst).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let state = listener_state(spawn_broker(rows.clone(), GivenUp::default()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 0 }), 1));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| row()["kind_state"]["last"] == 25, "the place after the burst").await;
    assert_eq!(doors.numbers(), burst);
    assert_eq!(row()["kind_state_seq"], 4, "written after items 10, 20 and 25");
}

/// An item that found no room in its trigger's queue is asked for again
/// as soon as the task is told the queue has room, on the connection it
/// holds, with no announcement from the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_with_no_room_is_asked_for_again_once_there_is_room() {
    let source = spawn_source("7", &[1, 2, 3, 4, 5, 6]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_from.lock().unwrap() = Some(5);
    let state = listener_state(spawn_broker(rows.clone(), GivenUp::default()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 3 }), 4));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| row()["kind_state"]["last"] == 4, "the place after the item that was taken").await;
    let room = state.registry.get(&token).expect("held here").room.clone();
    wait_until(|| doors.refused.load(std::sync::atomic::Ordering::SeqCst) >= 1, "item 5 finds no room").await;
    assert!(room.waits(), "the task says its source waits for room");
    assert_eq!(doors.numbers(), [4]);

    *doors.no_room_from.lock().unwrap() = None;
    room.make();
    wait_until(|| doors.numbers() == [4, 5, 6], "items 5 and 6, with nothing new announced").await;
    wait_until(|| row()["kind_state"]["last"] == 6, "the place after them").await;
    assert_eq!(*source.connections.lock().unwrap(), 1, "on the connection it held all along");
    assert!(!room.waits());
}

/// Once an item found room, its source waits for none: that is said
/// before the place is written, so whoever reads the place past the item
/// (or tells the waiting tasks there is room) never finds the task still
/// waiting for the room it was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_that_found_room_leaves_nothing_waiting_before_its_place_is_written() {
    let source = spawn_source("7", &[1, 2, 3, 4]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    let writes = PlaceWrites::held();
    let state = listener_state(spawn_broker_writing(rows.clone(), GivenUp::default(), writes.clone()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 3 }), 4));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| writes.asked.load(std::sync::atomic::Ordering::SeqCst) == 1, "the place's write, held").await;
    assert_eq!((doors.numbers(), row()["kind_state"]["last"].clone()), (vec![4], json!(3)), "the item is taken, its place not written yet");
    assert!(!state.registry.get(&token).expect("held here").room.waits(), "the item found room, so nothing waits for any");

    writes.through.add_permits(1);
    wait_until(|| row()["kind_state"]["last"] == 4, "the place after the item").await;
}

/// An item that has to wait while its trigger's queue is full is not
/// taken: the place stays before it, on the same connection, and the
/// stream's next announcement asks for it again, so it is handed on once
/// there is room, ahead of what came after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_with_no_room_stays_ahead_of_the_place_and_is_asked_for_again() {
    let source = spawn_source("7", &[1, 2, 3, 4, 5, 6]).await;
    let rows: Rows = Arc::default();
    let doors = Arc::new(FakeDoors::default());
    *doors.no_room_from.lock().unwrap() = Some(5);
    let state = listener_state(spawn_broker(rows.clone(), GivenUp::default()).await, doors.clone());
    let token = format!("sig-{}", uuid::Uuid::new_v4().simple());
    let kind = numbered_stream(&source.address);
    rows.lock().unwrap().insert(token.clone(), row_of(&token, &kind, json!({ "numbering": "7", "last": 3 }), 4));
    let row = || rows.lock().unwrap()[&token].clone();

    bring_up(&state, serde_json::from_value(row()).unwrap(), StartMode::Restore).await.expect("the stream comes up");
    wait_until(|| row()["kind_state"]["last"] == 4, "the place after the item that was taken").await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(doors.numbers(), [4], "item 5 found no room, and 6 does not overtake it");
    assert_eq!(row()["kind_state"]["last"], 4, "the place stays before item 5");

    *doors.no_room_from.lock().unwrap() = None;
    source.arrives(7);
    wait_until(|| doors.numbers() == [4, 5, 6, 7], "items 5 and 6 once there is room, then the new one").await;
    wait_until(|| row()["kind_state"]["last"] == 7, "the place after them").await;
    assert_eq!(*source.connections.lock().unwrap(), 1, "on the connection it held all along");
}
