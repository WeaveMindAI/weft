    //! Layer 3: a node's `_retry`. A failure that may pass by itself is
    //! tried again after a wait that is a wait of the run (held on its
    //! worker, paused with it, carried on by the next one); a failure that
    //! would not pass, a lost answer on a node that does not say doing it
    //! twice is safe, and a try that already sent or did something a new
    //! one would do again are final;
    //! `_error` takes the failure only once no try is left; a cancel
    //! during the wait ends the run cancelled.

    use super::*;
    use super::engine_test_rig::{birth_kicking, catalog, clients_on_paused_clock, drive, pausing_at_once, run_checked, test_manifest, Answers, AwaitTasks, MemJournal};
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    use weft_core::error::{WeftError, WeftResult};
    use weft_core::node::{Node, NodeOutput};
    use weft_core::retry::Temporary;
    use weft_core::{NodeCatalog, ProjectDefinition, RunContext};
    use weft_journal::RunEvent;

    /// How a flaky node's try fails.
    #[derive(Clone, Copy)]
    enum Fails {
        /// Busy for now.
        Busy,
        /// Busy, asking to be left alone this long.
        BusyFor(Duration),
        /// The answer was lost after the request went out.
        AnswerLost,
        /// The request itself is wrong.
        Wrong,
        /// Busy, after it already sent on `out`.
        BusyAfterSending,
    }

    /// Fails its first `failures` tries, then sends `out`.
    struct Flaky {
        failures: u32,
        how: Fails,
        starts: Arc<AtomicU32>,
    }
    test_manifest!(Flaky, "Flaky");
    #[async_trait]
    impl Node for Flaky {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let start = self.starts.fetch_add(1, Ordering::SeqCst);
            if start >= self.failures {
                return ctx.pulse_downstream(NodeOutput::new().set("out", "done")).await;
            }
            Err(match self.how {
                Fails::Busy => weft_core::error::temporary("the service is busy"),
                Fails::BusyFor(wait) => Temporary::nothing_done().after(wait).failure("the service is busy"),
                Fails::AnswerLost => Temporary::maybe_done().failure("the answer was lost"),
                Fails::Wrong => WeftError::NodeFailed("the request is wrong".into()),
                Fails::BusyAfterSending => {
                    ctx.pulse_downstream(NodeOutput::new().set("out", "half")).await?;
                    weft_core::error::temporary("the service is busy")
                }
            })
        }
    }

    /// Counts its starts and sends nothing.
    struct Counts {
        starts: Arc<AtomicU32>,
    }
    test_manifest!(Counts, "Counts");
    #[async_trait]
    impl Node for Counts {
        async fn run(&self, _ctx: RunContext) -> WeftResult<()> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// `node` (a `Flaky` with `retry` as its `_retry`) feeds `after` on
    /// `out` and `handler` on `_error`; `beside` runs next to it.
    fn project(retry: serde_json::Value, features: serde_json::Value) -> ProjectDefinition {
        let reads = |id: &str| json!({
            "id": id, "nodeType": "Counts", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
            "inputs": [{"name": "in", "portType": "String", "required": true}], "outputs": [],
            "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []
        });
        serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "nodes": [
                {
                    "id": "node", "nodeType": "Flaky", "label": null, "config": { "_retry": retry }, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [],
                    "outputs": [
                        {"name": "out", "portType": "String", "required": false},
                        {"name": "_error", "portType": "String", "required": false}
                    ],
                    "features": features, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []
                },
                reads("after"),
                reads("handler"),
                {
                    "id": "beside", "nodeType": "Counts", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [], "outputs": [],
                    "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []
                }
            ],
            "edges": [
                {"id": "a", "source": "node", "target": "after", "sourceHandle": "out", "targetHandle": "in"},
                {"id": "e", "source": "node", "target": "handler", "sourceHandle": "_error", "targetHandle": "in"}
            ],
            "groups": []
        }))
        .expect("project")
    }

    struct Counters {
        node: Arc<AtomicU32>,
        others: Arc<AtomicU32>,
    }

    fn nodes(failures: u32, how: Fails) -> (Arc<dyn NodeCatalog>, Counters) {
        let counters = Counters { node: Arc::new(AtomicU32::new(0)), others: Arc::new(AtomicU32::new(0)) };
        let catalog = catalog(vec![
            ("Flaky", Box::new(Flaky { failures, how, starts: counters.node.clone() })),
            ("Counts", Box::new(Counts { starts: counters.others.clone() })),
        ]);
        (catalog, counters)
    }

    /// A run of [`project`] on one worker, on the test's paused clock.
    struct Tried {
        run_id: RunId,
        project: Arc<ProjectDefinition>,
        catalog: Arc<dyn NodeCatalog>,
        journal: Arc<MemJournal>,
        tasks: Arc<AwaitTasks>,
        answers: Arc<Answers>,
        cancellation: Arc<CancellationFlag>,
        drive: tokio::task::JoinHandle<anyhow::Result<RunOutcome>>,
    }

    impl Tried {
        fn start(project: ProjectDefinition, catalog: Arc<dyn NodeCatalog>, settings: weft_core::run_settings::RunSettings) -> Self {
            Self::start_kicking(project, catalog, settings, &["node", "beside"])
        }

        fn start_kicking(project: ProjectDefinition, catalog: Arc<dyn NodeCatalog>, settings: weft_core::run_settings::RunSettings, kicked: &[&str]) -> Self {
            let run_id = weft_core::new_run_id();
            let journal = Arc::new(MemJournal::default());
            journal.seed(&birth_kicking(&project, run_id, kicked, settings));
            let project = Arc::new(project);
            Self::carry_on(run_id, project, catalog, journal)
        }

        /// A worker picking the run up from its record.
        fn carry_on(run_id: RunId, project: Arc<ProjectDefinition>, catalog: Arc<dyn NodeCatalog>, journal: Arc<MemJournal>) -> Self {
            let (tasks, answers) = (AwaitTasks::new(), Arc::new(Answers::default()));
            let clients = EngineClients {
                tasks: tasks.clone(),
                told: answers.told.clone(),
                runs: answers.clone(),
                ..clients_on_paused_clock(journal.clone())
            };
            let cancellation = CancellationFlag::new_arc();
            let drive = tokio::spawn(run_checked(project.clone(), catalog.clone(), run_id, journal.clone(), clients, cancellation.clone(), None));
            Self { run_id, project, catalog, journal, tasks, answers, cancellation, drive }
        }

        /// Once the node waits for its next try and the run asked for its
        /// answers past `reads` times: the token of that wait.
        async fn waiting(&self, after: Option<&str>, reads: usize) -> String {
            let token = match after {
                None => self.tasks.await_token().await,
                Some(earlier) => self.tasks.await_token_after(earlier).await,
            };
            self.answers.read_past(reads).await;
            token
        }

        fn events(&self) -> Vec<RunEvent> {
            self.journal.events_of(self.run_id)
        }

        async fn outcome(self) -> (RunOutcome, Vec<RunEvent>) {
            let outcome = self.drive.await.expect("the drive joins").expect("the drive runs");
            (outcome, self.journal.events_of(self.run_id))
        }
    }

    fn tries(events: &[RunEvent]) -> Vec<(u32, u32, u64, String)> {
        events
            .iter()
            .filter_map(|e| match e {
                RunEvent::NodeTryFailed { node_id, attempt, tries, wait_ms, error, .. } if node_id == "node" => {
                    Some((*attempt, *tries, *wait_ms, error.clone()))
                }
                _ => None,
            })
            .collect()
    }

    fn failed(events: &[RunEvent]) -> Option<String> {
        events.iter().find_map(|e| match e {
            RunEvent::NodeFailed { node_id, error, .. } if node_id == "node" => Some(error.clone()),
            _ => None,
        })
    }

    fn error_value(events: &[RunEvent]) -> Option<String> {
        events.iter().find_map(|e| match e {
            RunEvent::PortEmitted { node_id, port, value, .. } if node_id == "node" && port == "_error" => value.as_str().map(str::to_string),
            _ => None,
        })
    }

    fn count(events: &[RunEvent], matches: impl Fn(&RunEvent) -> bool) -> usize {
        events.iter().filter(|e| matches(e)).count()
    }

    /// A busy service is tried again once its wait is over, on the same
    /// worker: the body starts again, the try is on record with its wait
    /// (a timer of the run, under a number no wait of the body takes),
    /// and nothing else in the run starts twice.
    #[tokio::test(start_paused = true)]
    async fn a_temporary_failure_is_tried_again_and_succeeds() {
        let (catalog, counters) = nodes(1, Fails::Busy);
        let run = Tried::start(project(json!(3), json!({})), catalog, Default::default());
        let token = run.waiting(None, 0).await;
        let waiting = run.events();
        assert_eq!(counters.node.load(Ordering::SeqCst), 1, "the next try waits for its timer");
        assert!(failed(&waiting).is_none() && error_value(&waiting).is_none(), "a try with another to come fails nothing: {waiting:?}");
        run.answers.answer(token.clone(), json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 2, "the body ran again");
        // `beside`, and `after` on what the second try sent.
        assert_eq!(counters.others.load(Ordering::SeqCst), 2, "nothing else ran twice: {events:?}");
        let tried = tries(&events);
        assert_eq!(tried.len(), 1, "{events:?}");
        let (attempt, of, wait_ms, error) = &tried[0];
        assert_eq!((*attempt, *of), (1, 4), "`_retry: 3` is four tries in all");
        assert!((500..=1000).contains(wait_ms), "the first wait is a second, half of it random: {wait_ms}");
        assert!(error.contains("the service is busy"), "{error}");
        let registered = events.iter().find_map(|e| match e {
            RunEvent::SuspensionRegistered { node_id, token: on, wait_index, spec, .. } if node_id == "node" && *on == token => Some((*wait_index, spec.clone())),
            _ => None,
        });
        let (wait_index, spec) = registered.expect("the wait is on record");
        assert_eq!(wait_index, weft_core::retry::wait_index(1));
        assert_eq!(spec.kind, "timer", "{spec:?}");
        assert_eq!(count(&events, |e| matches!(e, RunEvent::NodeResumed { node_id, token: Some(on), .. } if node_id == "node" && *on == token)), 1, "{events:?}");
        assert!(failed(&events).is_none(), "{events:?}");
    }

    /// A failure that would fail the same way again is final at once,
    /// and its message says the node was not tried again.
    #[tokio::test]
    async fn a_final_failure_is_not_tried_again() {
        let (catalog, counters) = nodes(1, Fails::Wrong);
        let mut project = project(json!(3), json!({}));
        project.edges.retain(|edge| edge.id != "e");
        let (outcome, events) = drive(project, catalog, &["node", "beside"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        assert!(tries(&events).is_empty(), "{events:?}");
        let error = failed(&events).expect("the node failed");
        assert!(error.contains("the request is wrong") && error.contains("not tried again: this failure would not pass by itself"), "{error}");
    }

    /// The service's own `Retry-After` is the wait when it is the longer
    /// one; one past the node's longest wait is final, naming the setting.
    #[tokio::test(start_paused = true)]
    async fn the_wait_a_service_asks_for_is_honoured() {
        let (catalog, _) = nodes(1, Fails::BusyFor(Duration::from_secs(30)));
        let run = Tried::start(project(json!(3), json!({})), catalog, Default::default());
        let token = run.waiting(None, 0).await;
        run.answers.answer(token, json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(tries(&events).first().map(|tried| tried.2), Some(30_000), "{events:?}");

        let (catalog, counters) = nodes(1, Fails::BusyFor(Duration::from_secs(900)));
        let mut asks_too_long = project(json!(3), json!({}));
        asks_too_long.edges.retain(|edge| edge.id != "e");
        let (outcome, events) = drive(asks_too_long, catalog, &["node", "beside"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        let error = failed(&events).expect("the node failed");
        assert!(error.contains("900 s") && error.contains("\"longestWaitSecs\": 900"), "{error}");

        // With that longest wait written, it waits the 900 seconds.
        let (catalog, _) = nodes(1, Fails::BusyFor(Duration::from_secs(900)));
        let run = Tried::start(project(json!({ "times": 3, "longestWaitSecs": 900 }), json!({})), catalog, Default::default());
        let token = run.waiting(None, 0).await;
        run.answers.answer(token, json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(tries(&events).first().map(|tried| tried.2), Some(900_000), "{events:?}");
    }

    /// An answer lost after the request went out may have been carried
    /// out: final, unless the node's metadata says twice is safe.
    #[tokio::test(start_paused = true)]
    async fn a_lost_answer_is_tried_again_only_where_twice_is_safe() {
        let (catalog, counters) = nodes(1, Fails::AnswerLost);
        let mut unsafe_twice = project(json!(3), json!({}));
        unsafe_twice.edges.retain(|edge| edge.id != "e");
        let (outcome, events) = drive(unsafe_twice, catalog, &["node", "beside"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        let error = failed(&events).expect("the node failed");
        assert!(error.contains("may have been carried out") && error.contains("features.safeToRepeat"), "{error}");

        let (catalog, counters) = nodes(1, Fails::AnswerLost);
        let run = Tried::start(project(json!(3), json!({ "safeToRepeat": true })), catalog, Default::default());
        let token = run.waiting(None, 0).await;
        run.answers.answer(token, json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 2, "{events:?}");
    }

    /// The wait before a try is a pause of the run: with nothing else to
    /// do the run lets go of its worker, the firing on record as waiting
    /// on the try's timer, and the worker that takes the answer runs the
    /// body again. A worker that went away during the wait, before any
    /// pause was written, leaves the same thing: the firing is carried
    /// on, never failed as one a dead worker left running.
    #[tokio::test(start_paused = true)]
    async fn the_wait_before_a_try_survives_a_change_of_worker() {
        let (catalog, counters) = nodes(1, Fails::Busy);
        let run = Tried::start(project(json!(3), json!({})), catalog, pausing_at_once());
        let token = run.tasks.await_token().await;
        let (run_id, project, catalog, journal) = (run.run_id, run.project.clone(), run.catalog.clone(), run.journal.clone());
        let (outcome, paused) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Stalled), "the run pauses on the wait: {outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        assert_eq!(tries(&paused).len(), 1, "{paused:?}");
        assert_eq!(count(&paused, |e| matches!(e, RunEvent::NodeSuspended { node_id, token: Some(on), .. } if node_id == "node" && *on == token)), 1, "{paused:?}");

        // The worker died in the wait: its record stops at the failed try.
        let before_the_pause: Vec<RunEvent> = paused.iter().filter(|e| !matches!(e, RunEvent::NodeSuspended { .. })).cloned().collect();
        let lost = Arc::new(MemJournal::default());
        lost.seed(&before_the_pause);
        lost.seed(&[RunEvent::wait_answered(run_id, token.clone(), weft_core::primitive::WaitAnswer::Given { value: json!(null) }, 1)]);
        let (lost_catalog, lost_counters) = nodes(0, Fails::Busy);
        let (outcome, events) = Tried::carry_on(run_id, project.clone(), lost_catalog, lost).outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}: {events:?}");
        assert_eq!(lost_counters.node.load(Ordering::SeqCst), 1, "the next worker ran the next try");
        assert!(failed(&events).is_none(), "{events:?}");

        journal.seed(&[RunEvent::wait_answered(run_id, token, weft_core::primitive::WaitAnswer::Given { value: json!(null) }, 1)]);
        let (outcome, events) = Tried::carry_on(run_id, project, catalog, journal).outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}: {events:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 2, "the next worker ran the body again");
        assert_eq!(counters.others.load(Ordering::SeqCst), 2, "and nothing else again: {events:?}");
    }

    /// `_error` takes the failure only once no try is left, and the
    /// failure says so.
    #[tokio::test(start_paused = true)]
    async fn the_error_output_fires_only_after_the_last_try() {
        let (catalog, counters) = nodes(2, Fails::Busy);
        let run = Tried::start(project(json!(1), json!({})), catalog, Default::default());
        let token = run.waiting(None, 0).await;
        assert!(error_value(&run.events()).is_none(), "nothing on `_error` while a try is left: {:?}", run.events());
        run.answers.answer(token, json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "the failure is caught: {outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 2);
        let caught = error_value(&events).expect("the last failure goes to `_error`");
        assert!(caught.contains("the service is busy") && caught.contains("try 2 of 2"), "{caught}");
        assert_eq!(tries(&events).len(), 1, "one try was followed by another: {events:?}");
        // `beside`, and `handler` on the failure.
        assert_eq!(counters.others.load(Ordering::SeqCst), 2, "{events:?}");
    }

    /// Cancelling the run during the wait ends it there: no further try.
    #[tokio::test(start_paused = true)]
    async fn a_cancel_during_the_wait_ends_the_run() {
        let (catalog, counters) = nodes(1, Fails::Busy);
        let run = Tried::start(project(json!(3), json!({})), catalog, Default::default());
        run.waiting(None, 0).await;
        run.cancellation.cancel_because(weft_core::run::CancelCause::User);
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Cancelled { .. }), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1, "no try after the cancel");
        assert_eq!(count(&events, |e| matches!(e, RunEvent::NodeCancelled { node_id, .. } if node_id == "node")), 1, "{events:?}");
    }

    /// A try that already sent on an output is not run again: the node
    /// downstream may have run on what it sent.
    #[tokio::test]
    async fn a_try_that_sent_something_is_final() {
        let (catalog, counters) = nodes(1, Fails::BusyAfterSending);
        let mut project = project(json!(3), json!({}));
        project.edges.retain(|edge| edge.id != "e");
        let (outcome, events) = drive(project, catalog, &["node", "beside"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        let error = failed(&events).expect("the node failed");
        assert!(error.contains("not tried again: this try had already sent on an output"), "{error}");
    }

    /// A run that keeps no record has nothing to start a try from: the
    /// failure is final and says which setting brings the retry back.
    #[tokio::test]
    async fn a_run_that_keeps_no_record_is_not_tried_again() {
        let (catalog, counters) = nodes(1, Fails::Busy);
        let mut project = project(json!(3), json!({}));
        project.edges.retain(|edge| edge.id != "e");
        let run_id = weft_core::new_run_id();
        let journal = Arc::new(MemJournal::default());
        let settings = weft_core::run_settings::RunSettings::new(weft_core::run_settings::Keeping::Fast, false).expect("fast and unrecorded");
        journal.seed(&birth_kicking(&project, run_id, &["node", "beside"], settings));
        let clients = super::engine_test_rig::clients(journal.clone());
        let outcome = run_checked(Arc::new(project), catalog, run_id, journal, clients, CancellationFlag::new_arc(), None).await.expect("the drive runs");
        assert_eq!(counters.node.load(Ordering::SeqCst), 1);
        let RunOutcome::Failed { error, .. } = outcome else { panic!("the run fails: {outcome:?}") };
        assert!(error.contains("keeps no record") && error.contains("recorded"), "{error}");
    }

    /// A shop on the loopback: a POST to `/order` or `/pay` answers the
    /// next of `replies` (the last one for every call after), a GET 200.
    /// The paths asked, in order.
    async fn shop(replies: &'static [u16]) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = asked.clone();
        tokio::spawn(async move {
            let mut posts = 0usize;
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { return };
                let mut buf = vec![0u8; 8192];
                let read = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..read]).into_owned();
                let mut words = head.split(' ');
                let (method, path) = (words.next().unwrap_or("").to_string(), words.next().unwrap_or("").to_string());
                seen.lock().unwrap().push(format!("{method} {path}"));
                let status = match method.as_str() {
                    "POST" => {
                        posts += 1;
                        replies[(posts - 1).min(replies.len() - 1)]
                    }
                    _ => 200,
                };
                let _ = sock.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}").as_bytes()).await;
            }
        });
        (base, asked)
    }

    /// What a [`Shops`] body does before its last call, a POST to `/pay`.
    #[derive(Clone, Copy)]
    enum First {
        Nothing,
        /// A read.
        Reads,
        /// A POST that works.
        Orders,
        /// The same POST, its result kept (`once`).
        OrdersOnce,
        /// The same POST, its result dropped, before a `once` of other work.
        OrdersThenKeeps,
        /// The same, the POST ending while the `once` of other work runs.
        OrdersBesideAOnce,
        /// A call weft cannot see, said by the node.
        Mails,
        /// A file for the whole project.
        StoresForTheProject,
    }

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Progress {
        ordered: Option<bool>,
    }

    /// Two calls to a [`shop`]: whether a new try would do the first one
    /// again is what decides.
    struct Shops {
        base: String,
        first: First,
        starts: Arc<AtomicU32>,
    }
    test_manifest!(Shops, "Shops");
    #[async_trait]
    impl Node for Shops {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            use weft_core::access::client::{get_json, post_json};
            self.starts.fetch_add(1, Ordering::SeqCst);
            let (order, pay) = (format!("{}/order", self.base), format!("{}/pay", self.base));
            let mut state = ctx.keep(Progress::default()).await?;
            match self.first {
                First::Nothing => {}
                First::Reads => {
                    get_json(&ctx.http(), &order, "read the order").await?;
                }
                First::Orders => {
                    post_json(&ctx.http(), &order, &json!({}), "order").await?;
                }
                First::OrdersOnce => {
                    let http = ctx.http();
                    state
                        .once(|progress| &mut progress.ordered, async |_| {
                            post_json(&http, &order, &json!({}), "order").await?;
                            Ok(true)
                        })
                        .await?;
                }
                First::OrdersThenKeeps => {
                    post_json(&ctx.http(), &order, &json!({}), "order").await?;
                    state.once(|progress| &mut progress.ordered, async |_| Ok(true)).await?;
                }
                First::OrdersBesideAOnce => {
                    let http = ctx.http();
                    let (ordered, once_runs) = tokio::sync::oneshot::channel::<()>();
                    let beside = async {
                        post_json(&http, &order, &json!({}), "order").await?;
                        ordered.send(()).expect("the once waits for it");
                        Ok::<_, WeftError>(())
                    };
                    let kept = state.once(|progress| &mut progress.ordered, async |_| {
                        once_runs.await.expect("the order comes back");
                        Ok(true)
                    });
                    futures::try_join!(beside, kept)?;
                }
                First::Mails => ctx.done_outside("sent the mail")?,
                First::StoresForTheProject => {
                    ctx.storage(weft_core::storage::StorageScope::Project).put("x", "text/plain", "receipt.txt", None).await?;
                }
            }
            post_json(&ctx.http(), &pay, &json!({}), "pay").await?;
            ctx.pulse_downstream(NodeOutput::new().set("out", "paid")).await
        }
    }

    /// Run [`Shops`] until its shop answers `replies`: how it ended, how
    /// many times its body ran, and what it asked the shop.
    async fn shopping(first: First, replies: &'static [u16], features: serde_json::Value) -> (Option<String>, u32, Vec<String>) {
        let (base, asked) = shop(replies).await;
        let starts = Arc::new(AtomicU32::new(0));
        let catalog = catalog(vec![
            ("Flaky", Box::new(Shops { base, first, starts: starts.clone() })),
            ("Counts", Box::new(Counts { starts: Arc::default() })),
        ]);
        let mut project = project(json!(3), features);
        project.edges.retain(|edge| edge.id != "e");
        let run = Tried::start_kicking(project, catalog, Default::default(), &["node"]);
        // Answer the wait of every try as it comes; the run ends by itself.
        let (tasks, answers) = (run.tasks.clone(), run.answers.clone());
        let answering = tokio::spawn(async move {
            let mut token = tasks.await_token().await;
            answers.read_past(0).await;
            loop {
                answers.answer(token.clone(), json!(null));
                token = tasks.await_token_after(&token).await;
            }
        });
        let (_, events) = run.outcome().await;
        answering.abort();
        let asked = asked.lock().unwrap().clone();
        (failed(&events), starts.load(Ordering::SeqCst), asked)
    }

    /// The plain cases stay retried: one call refused for now, and one
    /// after a read, which a new try reads again.
    #[tokio::test]
    async fn one_refused_call_is_tried_again_even_after_a_read() {
        let (error, starts, asked) = shopping(First::Nothing, &[429, 200], json!({})).await;
        assert_eq!((error, starts, asked), (None, 2, vec!["POST /pay".to_string(), "POST /pay".into()]));
        let (error, starts, asked) = shopping(First::Reads, &[429, 200], json!({})).await;
        assert_eq!((error, starts), (None, 2));
        assert_eq!(asked, ["GET /order", "POST /pay", "GET /order", "POST /pay"]);
    }

    /// A body that already did something is never run again by itself: the
    /// order is placed once, whatever the call after it answers, and the
    /// failure says what stood in the way and both ways out.
    #[tokio::test]
    async fn a_try_that_did_something_before_the_failed_call_is_final() {
        for (first, had_done) in [
            (First::Orders, "sent a POST request to '127.0.0.1'"),
            (First::OrdersThenKeeps, "sent a POST request to '127.0.0.1'"),
            (First::OrdersBesideAOnce, "sent a POST request to '127.0.0.1'"),
            (First::Mails, "sent the mail"),
            (First::StoresForTheProject, "stored the file 'receipt.txt'"),
        ] {
            let replies: &'static [u16] = if matches!(first, First::Orders | First::OrdersThenKeeps | First::OrdersBesideAOnce) { &[200, 429, 200] } else { &[429, 200] };
            let (error, starts, asked) = shopping(first, replies, json!({})).await;
            let error = error.expect("the node failed");
            assert_eq!(starts, 1, "{asked:?}");
            assert!(
                error.contains(&format!("this one had already {had_done}")) && error.contains("features.safeToRepeat") && error.contains("ctx.keep"),
                "{error}"
            );
        }
    }

    /// The two ways out: the node says its work is safe to do twice, and
    /// everything runs again; or it kept the first call's result, and only
    /// the call that failed goes out again.
    #[tokio::test]
    async fn a_node_that_says_twice_is_safe_or_keeps_its_progress_is_tried_again() {
        let (error, starts, asked) = shopping(First::Orders, &[200, 429, 200], json!({ "safeToRepeat": true })).await;
        assert_eq!((error, starts), (None, 2));
        assert_eq!(asked, ["POST /order", "POST /pay", "POST /order", "POST /pay"]);
        let (error, starts, asked) = shopping(First::OrdersOnce, &[200, 429, 200], json!({})).await;
        assert_eq!((error, starts), (None, 2));
        assert_eq!(asked, ["POST /order", "POST /pay", "POST /pay"], "the order went out once");
    }

    /// Which program call a [`Calls`] body makes.
    #[derive(Clone, Copy)]
    enum Asks {
        /// Declares a project, whose id is the call's own.
        Declares,
        /// Gives an instance a value.
        Sets,
    }

    /// Makes one program call, about `asks` in turn (one per start), and is
    /// busy after it on every start but the last. `keeps`: the call is in a
    /// `once`.
    struct Calls {
        what: Asks,
        asks: &'static [&'static str],
        keeps: bool,
        starts: Arc<AtomicU32>,
    }
    test_manifest!(Calls, "Calls");
    #[async_trait]
    impl Node for Calls {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let start = self.starts.fetch_add(1, Ordering::SeqCst) as usize;
            let mut state = ctx.keep(Progress::default()).await?;
            let call = async || match self.what {
                Asks::Declares => ctx.projects().declare(self.asks[start]).await.map(drop),
                Asks::Sets => ctx.values().instance("shop").set("form", "text", json!(self.asks[start])).apply().await.map(drop),
            };
            if self.keeps {
                state.once(|progress| &mut progress.ordered, async |_| call().await.map(|_| true)).await?;
            } else {
                call().await?;
            }
            if start + 1 < self.asks.len() {
                return Err(weft_core::error::temporary("the service is busy"));
            }
            ctx.pulse_downstream(NodeOutput::new().set("out", "set")).await
        }
    }

    /// Run [`Calls`]: how it ended, its starts, and the keys of its calls.
    async fn calling(
        what: Asks,
        asks: &'static [&'static str],
        keeps: bool,
        features: serde_json::Value,
    ) -> (Option<String>, u32, Vec<String>) {
        let starts = Arc::new(AtomicU32::new(0));
        let catalog = catalog(vec![
            ("Flaky", Box::new(Calls { what, asks, keeps, starts: starts.clone() })),
            ("Counts", Box::new(Counts { starts: Arc::default() })),
        ]);
        let mut project = project(json!(3), features);
        project.edges.retain(|edge| edge.id != "e");
        let run = Tried::start_kicking(project, catalog, Default::default(), &["node"]);
        let (tasks, answers) = (run.tasks.clone(), run.answers.clone());
        let answering = tokio::spawn({
            let tasks = tasks.clone();
            async move {
                let token = tasks.await_token().await;
                answers.read_past(0).await;
                answers.answer(token, json!(null));
            }
        });
        let (_, events) = run.outcome().await;
        answering.abort();
        let calls = tasks.program_calls.lock().unwrap().clone();
        (failed(&events), starts.load(Ordering::SeqCst), calls)
    }

    /// A program call the install forgets once it answered it would be
    /// carried out again by a new try, so none follows.
    #[tokio::test(start_paused = true)]
    async fn a_try_that_changed_something_in_the_program_is_final() {
        let (error, starts, calls) = calling(Asks::Sets, &["a", "a"], false, json!({})).await;
        let error = error.expect("the node failed");
        assert_eq!((starts, calls.len()), (1, 1), "the value was set once");
        assert!(error.contains("this one had already made the call 'weft.") && error.contains("ctx.keep"), "{error}");

        let (error, starts, calls) = calling(Asks::Sets, &["a", "a"], true, json!({})).await;
        assert_eq!((error, starts, calls.len()), (None, 2, 1), "its result was kept");
    }

    /// A new try is held to the program calls the failed one made that name
    /// what they make: the same call again finds it; another in
    /// its place could be the same thing in other words, so it is not
    /// made and the node fails for good. A call whose result the node kept
    /// is behind it.
    #[tokio::test(start_paused = true)]
    async fn a_new_try_makes_the_program_calls_of_the_failed_one_or_none() {
        let (error, starts, calls) = calling(Asks::Declares, &["a", "a"], false, json!({})).await;
        assert_eq!((error, starts, calls.len()), (None, 2, 2));
        assert_eq!(calls[0], calls[1], "one call, asked for twice");

        let (error, starts, calls) = calling(Asks::Declares, &["a", "b", "c"], false, json!({})).await;
        let error = error.expect("the node failed");
        assert_eq!((starts, calls.len()), (2, 1), "the other call never went out");
        assert!(error.contains("an earlier try of this node made the call") && error.contains("`once`") && error.contains("features.safeToRepeat"), "{error}");

        let (error, starts, calls) = calling(Asks::Declares, &["a", "b"], true, json!({})).await;
        assert_eq!((error, starts, calls.len()), (None, 2, 1), "its result was kept");

        let (error, starts, calls) = calling(Asks::Declares, &["a", "b"], false, json!({ "safeToRepeat": true })).await;
        assert_eq!((error, starts, calls.len()), (None, 2, 2));
    }

    /// Says whether another try could follow, as its body sees it, and
    /// whether weft knows it as a body at all, and is busy.
    struct Looks {
        seen: Arc<std::sync::Mutex<Vec<(bool, bool)>>>,
    }
    test_manifest!(Looks, "Looks");
    #[async_trait]
    impl Node for Looks {
        async fn run(&self, _ctx: RunContext) -> WeftResult<()> {
            self.seen.lock().unwrap().push((weft_core::retry::current().is_some(), weft_core::retry::in_a_body()));
            Err(weft_core::error::temporary("the service is busy"))
        }
    }

    /// Whether a try could follow is settled before the body starts: in a
    /// run that cannot try again, and on the last try, the body runs as
    /// one without `_retry` does (`HttpRequest` hands its 503 out). It is
    /// still known as a body, so what it opens is not blamed on another.
    #[tokio::test]
    async fn a_body_no_try_can_follow_runs_as_one_without_retry() {
        use weft_core::run_settings::{Keeping, RunSettings};
        for (settings, expected) in [
            (RunSettings::default(), vec![(true, true), (false, true)]),
            (RunSettings::new(Keeping::Fast, false).expect("fast and unrecorded"), vec![(false, true)]),
        ] {
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let catalog = catalog(vec![
                ("Flaky", Box::new(Looks { seen: seen.clone() })),
                ("Counts", Box::new(Counts { starts: Arc::default() })),
            ]);
            let run = Tried::start_kicking(project(json!(1), json!({})), catalog, settings, &["node"]);
            if expected.len() > 1 {
                let token = run.waiting(None, 0).await;
                run.answers.answer(token, json!(null));
            }
            run.outcome().await;
            assert_eq!(*seen.lock().unwrap(), expected, "{settings:?}");
        }
    }

    /// Fetches a file into storage.
    struct Fetches {
        url: String,
    }
    test_manifest!(Fetches, "Fetches");
    #[async_trait]
    impl Node for Fetches {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.storage(weft_core::storage::StorageScope::Run).put_from_url(&self.url, None, None, None).await.map(drop)
        }
    }

    /// A node without `_retry` reads the same words it always did when a
    /// file it fetches stops arriving.
    #[tokio::test]
    async fn a_file_cut_short_says_which_stream_was_cut() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = sock.read(&mut [0u8; 8192]).await;
            let _ = sock.write_all(b"HTTP/1.1 200 X\r\ncontent-length: 50\r\nconnection: close\r\n\r\nhalf").await;
        });
        let catalog = catalog(vec![
            ("Flaky", Box::new(Fetches { url })),
            ("Counts", Box::new(Counts { starts: Arc::default() })),
        ]);
        let mut project = project(json!(1), json!({}));
        project.edges.retain(|edge| edge.id != "e");
        project.nodes[0].config.as_object_mut().expect("a config").remove("_retry");
        let (_, events) = drive(project, catalog, &["node"]).await;
        let error = failed(&events).expect("the node failed");
        assert!(error.contains("fetch stream: "), "{error}");
    }

    /// The last try fails with the same error a node without `_retry`
    /// gets: nothing follows it, so nothing is marked.
    #[tokio::test]
    async fn a_service_that_stays_busy_fails_on_the_last_try() {
        let (error, starts, _) = shopping(First::Nothing, &[429], json!({})).await;
        let error = error.expect("the node failed");
        assert_eq!(starts, 4);
        assert!(error.contains("answered 429") && error.contains("(try 4 of 4)"), "{error}");
    }

    /// Hands the loop its list.
    struct Hands;
    test_manifest!(Hands, "Hands");
    #[async_trait]
    impl Node for Hands {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("items", json!([1, 2, 3]))).await
        }
    }

    /// A loop's body, busy the first time it is handed 2: writes down
    /// every value it starts on and passes on the ones it gets through.
    struct BusyOnTwo {
        started_on: Arc<std::sync::Mutex<Vec<i64>>>,
    }
    test_manifest!(BusyOnTwo, "BusyOnTwo");
    #[async_trait]
    impl Node for BusyOnTwo {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let value: i64 = ctx.inputs.get("value")?;
            let first_of_two = {
                let mut started_on = self.started_on.lock().unwrap();
                started_on.push(value);
                value == 2 && started_on.iter().filter(|seen| **seen == 2).count() == 1
            };
            if first_of_two {
                return Err(weft_core::error::temporary("the service is busy"));
            }
            ctx.pulse_downstream(NodeOutput::new().set("value", value)).await
        }
    }

    /// Writes down the list the loop gathered.
    struct Gathered {
        list: Arc<std::sync::Mutex<Option<serde_json::Value>>>,
    }
    test_manifest!(Gathered, "Gathered");
    #[async_trait]
    impl Node for Gathered {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            *self.list.lock().unwrap() = Some(ctx.inputs.get("value")?);
            Ok(())
        }
    }

    /// In a parallel loop, the iteration whose node failed is the only
    /// one tried again: the others ran once, the try is on record at
    /// that iteration, and the loop gathers every value in its place.
    #[tokio::test(start_paused = true)]
    async fn a_node_in_a_loop_tries_again_only_the_iteration_that_failed() {
        let project: ProjectDefinition = serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "nodes": [
                {
                    "id": "lister", "nodeType": "Hands", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [], "outputs": [{"name": "items", "portType": "List[Number]", "required": false}],
                    "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []
                },
                {
                    "id": "l__in", "nodeType": "LoopIn", "label": null,
                    "config": {"parentId": "l", "parallel": true, "over": ["items"], "carry": []},
                    "position": {"x": 0.0, "y": 0.0},
                    "inputs": [{"name": "items", "portType": "List[Number]", "required": true}],
                    "outputs": [
                        {"name": "items", "portType": "Number", "required": false},
                        {"name": "index", "portType": "Number", "required": false}
                    ],
                    "features": {}, "scope": [], "requiresInfra": false, "images": [],
                    "groupBoundary": {"groupId": "l", "role": "In"}
                },
                {
                    "id": "node", "nodeType": "BusyOnTwo", "label": null, "config": {"_retry": 3}, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [{"name": "value", "portType": "Number", "required": true}],
                    "outputs": [{"name": "value", "portType": "Number", "required": false}],
                    "features": {}, "scope": ["l"], "groupBoundary": null, "requiresInfra": false, "images": []
                },
                {
                    "id": "sink", "nodeType": "Gathered", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [{"name": "value", "portType": "List[Number | Null]", "required": true}], "outputs": [],
                    "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []
                },
                {
                    "id": "l__out", "nodeType": "LoopOut", "label": null,
                    "config": {"parentId": "l"}, "position": {"x": 0.0, "y": 0.0},
                    "inputs": [
                        {"name": "results", "portType": "Number", "required": false, "optional": true},
                        {"name": "done", "portType": "Boolean", "required": false, "optional": true}
                    ],
                    "outputs": [{"name": "results", "portType": "List[Number | Null]", "required": true}],
                    "features": {}, "scope": [], "requiresInfra": false, "images": [],
                    "groupBoundary": {"groupId": "l", "role": "Out"}
                }
            ],
            "edges": [
                {"id": "e1", "source": "lister", "sourceHandle": "items", "target": "l__in", "targetHandle": "items"},
                {"id": "e2", "source": "l__in", "sourceHandle": "items", "target": "node", "targetHandle": "value"},
                {"id": "e3", "source": "node", "sourceHandle": "value", "target": "l__out", "targetHandle": "results"},
                {"id": "e4", "source": "l__out", "sourceHandle": "results", "target": "sink", "targetHandle": "value"}
            ],
            "groups": [{"id": "l", "kind": "loop", "nodeIds": ["node"], "loopConfig": {"parallel": true, "over": ["items"], "carry": []}}]
        }))
        .expect("the loop project");
        let started_on = Arc::new(std::sync::Mutex::new(Vec::new()));
        let list = Arc::new(std::sync::Mutex::new(None));
        let catalog = catalog(vec![
            ("Hands", Box::new(Hands)),
            ("BusyOnTwo", Box::new(BusyOnTwo { started_on: started_on.clone() })),
            ("Gathered", Box::new(Gathered { list: list.clone() })),
        ]);
        let run = Tried::start_kicking(project, catalog, Default::default(), &["lister"]);
        let token = run.waiting(None, 0).await;
        run.answers.answer(token, json!(null));
        let (outcome, events) = run.outcome().await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        let mut started_on = started_on.lock().unwrap().clone();
        started_on.sort();
        assert_eq!(started_on, vec![1, 2, 2, 3], "only the iteration that failed ran again");
        let tried_at: Vec<Vec<u32>> = events
            .iter()
            .filter_map(|e| match e {
                RunEvent::NodeTryFailed { node_id, frames, .. } if node_id == "node" => Some(weft_core::frames::loop_indices(frames)),
                _ => None,
            })
            .collect();
        assert_eq!(tried_at, vec![vec![1]], "the try is on record at its iteration: {events:?}");
        assert_eq!(*list.lock().unwrap(), Some(json!([1, 2, 3])), "{events:?}");
    }
