    //! Layer 3: what a wire carries. A port value is small by rule
    //! (`weft_core::storage::MAX_WIRE_VALUE_BYTES`): a text that is more is
    //! cut and its cut is on the record, an output declared `File` is
    //! stored whole, and what has no safe cut fails at the node that sent
    //! it, with the refusal in the journal, instead of on a journal write
    //! downstream.

    use super::*;
    use super::engine_test_rig::{birth_kicking, catalog, clients, drive, human_form, pausing_at_once, run_checked, test_manifest, wait_once, AwaitTasks, MemJournal};
    use async_trait::async_trait;
    use serde_json::json;
    use weft_core::error::WeftResult;
    use weft_core::node::{Node, NodeOutput};
    use weft_core::{RunContext, ProjectDefinition};
    use weft_journal::RunEvent;

    /// Emits a string of `bytes` characters on `out`.
    struct Heavy {
        bytes: usize,
    }
    test_manifest!(Heavy, "Heavy");
    #[async_trait]
    impl Node for Heavy {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("out", json!("x".repeat(self.bytes)))).await
        }
    }

    /// Reads its input and emits nothing.
    struct Sink;
    test_manifest!(Sink, "Sink");
    #[async_trait]
    impl Node for Sink {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let _: String = ctx.inputs.get("in")?;
            Ok(())
        }
    }

    fn nodes(heavy: Heavy) -> Arc<dyn weft_core::NodeCatalog> {
        catalog(vec![("Heavy", Box::new(heavy)), ("Sink", Box::new(Sink))])
    }

    fn project() -> ProjectDefinition {
        serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "nodes": [
                {"id": "heavy", "nodeType": "Heavy", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
                 "inputs": [], "outputs": [{"name": "out", "portType": "String", "required": false}],
                 "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []},
                {"id": "sink", "nodeType": "Sink", "label": null, "config": null, "position": {"x": 1.0, "y": 0.0},
                 "inputs": [{"name": "in", "portType": "String", "required": true}], "outputs": [],
                 "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []}
            ],
            "edges": [{"id": "e", "source": "heavy", "target": "sink", "sourceHandle": "out", "targetHandle": "in"}],
            "groups": []
        }))
        .unwrap()
    }

    /// `project()`, output `out` of `heavy` typed `ty` and treated as
    /// `shape` says (`NodeDefinition::output_shapes`); `sink` takes `takes`.
    fn shaped(ty: &str, shape: serde_json::Value, takes: &str) -> ProjectDefinition {
        let mut project = serde_json::to_value(project()).unwrap();
        project["nodes"][0]["outputs"][0]["portType"] = json!(ty);
        project["nodes"][0]["outputShapes"] = shape;
        project["nodes"][1]["inputs"][0]["portType"] = json!(takes);
        serde_json::from_value(project).unwrap()
    }

    fn emitted(events: &[RunEvent]) -> Vec<serde_json::Value> {
        events
            .iter()
            .filter_map(|e| match e {
                RunEvent::PortEmitted { node_id, port, value, .. } if node_id == "heavy" && port == "out" => Some(value.as_ref().clone()),
                _ => None,
            })
            .collect()
    }

    fn weighed(events: &[RunEvent]) -> Vec<weft_core::storage::fit::OutputWeight> {
        events
            .iter()
            .filter_map(|e| match e {
                RunEvent::OutputWeighed { node_id, port, weight, .. } if node_id == "heavy" && port == "out" => Some(weight.clone()),
                _ => None,
            })
            .collect()
    }

    fn failed(events: &[RunEvent]) -> String {
        events
            .iter()
            .find_map(|e| match e {
                RunEvent::NodeFailed { node_id, error, .. } if node_id == "heavy" => Some(error.clone()),
                _ => None,
            })
            .expect("the emitting node failed")
    }

    /// The record holds the text as it was cut (what a replay folds), its
    /// weight, and one line of log saying so; the run goes on. `drive`
    /// holds the folded record to the live tables.
    #[tokio::test]
    async fn an_oversize_text_is_cut_and_its_cut_is_on_the_record() {
        use weft_core::storage::MAX_WIRE_VALUE_BYTES;
        let sent = "x".repeat(MAX_WIRE_VALUE_BYTES);
        let (outcome, events) = drive(project(), nodes(Heavy { bytes: sent.len() }), &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(emitted(&events), [json!(sent[..MAX_WIRE_VALUE_BYTES - 2])]);
        let [weight] = weighed(&events).try_into().expect("one mark");
        assert_eq!(weight.bytes, MAX_WIRE_VALUE_BYTES as u64 + 2);
        assert_eq!(weight.cut.expect("cut").kept_bytes, MAX_WIRE_VALUE_BYTES as u64);
        let logged: Vec<&str> = events
            .iter()
            .filter_map(|e| match e {
                RunEvent::LogLine { node_id, level, message, .. } if node_id == "heavy" && level == "warn" => Some(message.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(logged[0].contains("output 'out' of 'heavy' weighed 101 KB") && logged[0].contains("`-> (out: File)`"), "{logged:?}");
    }

    /// An output that only came close is marked, with nothing logged, and
    /// an ordinary one leaves no trace of its weight.
    #[tokio::test]
    async fn an_output_close_to_the_limit_is_marked_and_a_small_one_is_not() {
        let near = weft_core::storage::fit::NEAR_WIRE_LIMIT_BYTES;
        let (_, events) = drive(project(), nodes(Heavy { bytes: near }), &["heavy"]).await;
        assert!(matches!(weighed(&events).as_slice(), [weight] if weight.cut.is_none()), "{events:?}");
        assert!(!events.iter().any(|e| matches!(e, RunEvent::LogLine { .. })), "{events:?}");
        let (_, events) = drive(project(), nodes(Heavy { bytes: near / 2 }), &["heavy"]).await;
        assert!(weighed(&events).is_empty(), "{events:?}");
    }

    /// Its node says a cut would lose something: the node fails, naming
    /// the way out, and nothing was sent.
    #[tokio::test]
    async fn an_oversize_value_with_no_safe_cut_fails_the_node_that_emitted_it() {
        let project = shaped("String", json!({ "out": "never" }), "String");
        let (outcome, events) = drive(project, nodes(Heavy { bytes: weft_core::storage::MAX_WIRE_VALUE_BYTES }), &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        let error = failed(&events);
        assert!(error.contains("port 'out' of 'heavy' carries 101 KB") && error.contains("`-> (out: File)`"), "{error}");
        assert!(emitted(&events).is_empty() && weighed(&events).is_empty(), "{events:?}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::NodeSkipped { node_id, .. } if node_id == "sink")), "{events:?}");
    }

    /// Nothing in the run reads the output, so its weight fails nobody: the
    /// node goes on, its record holds nothing of the value, and one line of
    /// log says so.
    #[tokio::test]
    async fn an_oversize_value_nothing_reads_is_left_out() {
        let mut project = shaped("String", json!({ "out": "never" }), "String");
        project.edges.clear();
        let (outcome, events) = drive(project, nodes(Heavy { bytes: weft_core::storage::MAX_WIRE_VALUE_BYTES }), &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert!(emitted(&events).is_empty(), "{events:?}");
        assert!(matches!(weighed(&events).as_slice(), [weight] if weight.left_out), "{events:?}");
        let logged = events.iter().filter(|e| matches!(e, RunEvent::LogLine { message, .. } if message.contains("Nothing in this run reads it")));
        assert_eq!(logged.count(), 1, "{events:?}");
    }

    /// Stores its text itself, a piece at a time, when the program asks for
    /// a file; `asks` is whether it checks first.
    struct Streams {
        asks: bool,
    }
    test_manifest!(Streams, "Heavy");
    #[async_trait]
    impl Node for Streams {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            if self.asks && !ctx.stores_whole("out") {
                return ctx.pulse_downstream(NodeOutput::new().set("out", json!("small"))).await;
            }
            let pieces = futures::stream::iter([Ok(bytes::Bytes::from("a,b\n")), Ok(bytes::Bytes::from("1,2\n"))]);
            let file = ctx.storage(weft_core::storage::StorageScope::Run).put_stream(Box::pin(pieces), "text/csv", "rows.csv", None).await?;
            ctx.pulse_downstream(NodeOutput::new().set_stored("out", file)).await
        }
    }

    /// A file the node stored itself goes out as it is, and only on an
    /// output the program declared `File` for weft to store.
    #[tokio::test]
    async fn a_file_the_node_stored_goes_out_untouched() {
        let file = || shaped("File", json!({ "out": { "storedWhole": "String" } }), "File");
        let text = || shaped("String", json!({}), "String");
        let run = |project, asks| drive(project, catalog(vec![("Heavy", Box::new(Streams { asks })), ("Sink", Box::new(Takes))]), &["heavy"]);
        let (outcome, events) = run(file(), true).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?} {events:?}");
        let [sent] = emitted(&events).try_into().expect("one emission");
        let sent = weft_core::storage::StoredFile::from_value(&sent).expect("a stored file");
        assert_eq!((sent.filename.as_str(), sent.mime_type.as_str(), sent.size_bytes), ("rows.csv", "text/csv", 8));
        let (outcome, events) = run(text(), true).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert_eq!(emitted(&events), [json!("small")]);
        let (_, events) = run(text(), false).await;
        assert!(failed(&events).contains("did not declare it `File`"), "{}", failed(&events));
    }

    /// Sends each of its values on `out`, one call each; the last call's
    /// refusal is its own.
    struct Sends(Vec<serde_json::Value>);
    test_manifest!(Sends, "Heavy");
    #[async_trait]
    impl Node for Sends {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            for value in &self.0 {
                ctx.pulse_downstream(NodeOutput::new().set("out", value.clone())).await?;
            }
            Ok(())
        }
    }

    /// Takes any input.
    struct Takes;
    test_manifest!(Takes, "Sink");
    #[async_trait]
    impl Node for Takes {
        async fn run(&self, _: RunContext) -> WeftResult<()> {
            Ok(())
        }
    }

    /// Run `Sends(values)` with `out` declared `File`, `sends` the type
    /// the node sends there: the outcome, the record and the files stored.
    async fn filed(sends: &str, values: Vec<serde_json::Value>) -> (RunOutcome, Vec<RunEvent>, Vec<(String, bytes::Bytes)>) {
        let project = Arc::new(shaped("File", json!({ "out": { "storedWhole": sends } }), "File"));
        let run_id = weft_core::new_run_id();
        let journal = Arc::new(MemJournal::default());
        journal.seed(&birth_kicking(&project, run_id, &["heavy"], pausing_at_once()));
        let fake = crate::storage::FakeWorkerStorage::new();
        let clients = crate::context::EngineClients { storage: fake.clone(), ..clients(journal.clone()) };
        let cat = catalog(vec![("Heavy", Box::new(Sends(values))), ("Sink", Box::new(Takes))]);
        let outcome = run_checked(project, cat, run_id, journal.clone(), clients, CancellationFlag::new_arc(), None).await.expect("it drives");
        (outcome, journal.events_of(run_id), fake.stored())
    }

    /// A declared `File` holds the whole value, however big or small, and
    /// the wire and the record carry the stored file alone.
    #[tokio::test]
    async fn an_output_declared_file_is_stored_whole() {
        for (sends, value, name, bytes) in [
            ("String", json!("x".repeat(300_000)), "out.txt", "x".repeat(300_000)),
            ("String", json!("hi"), "out.txt", "hi".to_string()),
            ("JsonDict | String", json!({ "a": [1, 2] }), "out.json", r#"{"a":[1,2]}"#.to_string()),
        ] {
            let (outcome, events, stored) = filed(sends, vec![value]).await;
            assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?} {events:?}");
            assert_eq!(stored, [(name.to_string(), bytes::Bytes::from(bytes.clone()))]);
            let [sent] = emitted(&events).try_into().expect("one emission");
            let file = weft_core::storage::StoredFile::from_value(&sent).expect("a stored file");
            assert_eq!((file.filename.as_str(), file.size_bytes), (name, bytes.len() as u64));
            assert!(weighed(&events).is_empty(), "a stored output is no weight on a wire");
        }
    }

    /// A call the port rule refuses, or one holding a secret, stores
    /// nothing: no wire would ever carry the file.
    #[tokio::test]
    async fn a_refused_call_stores_no_file() {
        let (outcome, events, stored) = filed("String", vec![json!("one"), json!("two")]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(stored, [("out.txt".to_string(), bytes::Bytes::from("one"))], "{events:?}");

        let secret = json!({ weft_core::secret::SECRET_MARKER_KEY: { "secretId": uuid::Uuid::nil() } });
        let (outcome, events, stored) = filed("Json", vec![json!({ "key": secret })]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        assert!(failed(&events).contains("holds a secret"), "{}", failed(&events));
        assert!(stored.is_empty(), "{stored:?}");
    }

    /// Sends `out` before it waits, and another text there when the body
    /// runs again, as a body that reads a clock would.
    struct Pauses(std::sync::atomic::AtomicU32);
    test_manifest!(Pauses, "Heavy");
    #[async_trait]
    impl Node for Pauses {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let body = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ctx.pulse_downstream(NodeOutput::new().set("out", json!(format!("body {body}")))).await?;
            wait_once(&ctx, human_form()).await?;
            Ok(())
        }
    }

    /// The body run again after a pause stores nothing for a port that
    /// already went out: its file would be one no wire carries.
    #[tokio::test]
    async fn a_body_run_again_after_a_pause_stores_no_second_file() {
        let project = Arc::new(shaped("File", json!({ "out": { "storedWhole": "String" } }), "File"));
        let run_id = weft_core::new_run_id();
        let journal = Arc::new(MemJournal::default());
        journal.seed(&birth_kicking(&project, run_id, &["heavy"], pausing_at_once()));
        let tasks = AwaitTasks::new();
        let storage = crate::storage::FakeWorkerStorage::new();
        let cat = catalog(vec![("Heavy", Box::new(Pauses(Default::default()))), ("Sink", Box::new(Takes))]);
        let drive = || {
            let clients = crate::context::EngineClients { storage: storage.clone(), tasks: tasks.clone(), ..clients(journal.clone()) };
            run_checked(project.clone(), cat.clone(), run_id, journal.clone(), clients, CancellationFlag::new_arc(), None)
        };
        let paused = drive().await.expect("the first drive runs");
        assert!(matches!(paused, RunOutcome::Stalled), "{paused:?}");
        let token = tasks.minted().expect("the wait registered");
        journal.seed(&[RunEvent::wait_answered(run_id, token, weft_core::primitive::WaitAnswer::Given { value: json!("ok") }, 1)]);
        let resumed = drive().await.expect("the second drive runs");
        assert!(matches!(resumed, RunOutcome::Completed), "{resumed:?}");
        assert_eq!(storage.stored(), [("out.txt".to_string(), bytes::Bytes::from("body 0"))]);
        assert_eq!(emitted(&journal.events_of(run_id)).len(), 1);
    }

    /// An output left out before a pause is left out again by the body run
    /// again, and the record says it once, in its mark and in its log.
    #[tokio::test]
    async fn an_output_left_out_before_a_pause_is_said_once() {
        struct LeavesOut;
        test_manifest!(LeavesOut, "Heavy");
        #[async_trait]
        impl Node for LeavesOut {
            async fn run(&self, ctx: RunContext) -> WeftResult<()> {
                let heavy = "x".repeat(weft_core::storage::MAX_WIRE_VALUE_BYTES);
                ctx.pulse_downstream(NodeOutput::new().set("out", json!(heavy))).await?;
                wait_once(&ctx, human_form()).await?;
                Ok(())
            }
        }
        let mut project = shaped("String", json!({ "out": "never" }), "String");
        project.edges.clear();
        let project = Arc::new(project);
        let run_id = weft_core::new_run_id();
        let journal = Arc::new(MemJournal::default());
        journal.seed(&birth_kicking(&project, run_id, &["heavy"], pausing_at_once()));
        let tasks = AwaitTasks::new();
        let cat = catalog(vec![("Heavy", Box::new(LeavesOut)), ("Sink", Box::new(Takes))]);
        let drive = || {
            let clients = crate::context::EngineClients { tasks: tasks.clone(), ..clients(journal.clone()) };
            run_checked(project.clone(), cat.clone(), run_id, journal.clone(), clients, CancellationFlag::new_arc(), None)
        };
        assert!(matches!(drive().await.expect("the first drive runs"), RunOutcome::Stalled));
        let token = tasks.minted().expect("the wait registered");
        journal.seed(&[RunEvent::wait_answered(run_id, token, weft_core::primitive::WaitAnswer::Given { value: json!("ok") }, 1)]);
        let resumed = drive().await.expect("the second drive runs");
        assert!(matches!(resumed, RunOutcome::Completed), "{resumed:?}");
        let events = journal.events_of(run_id);
        assert_eq!(weighed(&events).len(), 1, "{events:?}");
        assert_eq!(events.iter().filter(|e| matches!(e, RunEvent::LogLine { .. })).count(), 1, "{events:?}");
    }

    /// A call that fails to store one of its outputs claims none of them,
    /// the one it left out included: the node can send the whole call
    /// again.
    #[tokio::test]
    async fn a_call_that_fails_to_store_can_be_sent_again() {
        struct SendsAgain;
        test_manifest!(SendsAgain, "Heavy");
        #[async_trait]
        impl Node for SendsAgain {
            async fn run(&self, ctx: RunContext) -> WeftResult<()> {
                let heavy = "x".repeat(weft_core::storage::MAX_WIRE_VALUE_BYTES);
                let call = || NodeOutput::new().set("out", json!("kept")).set("unread", json!(heavy));
                let why = ctx.pulse_downstream(call()).await.expect_err("the store is down");
                assert!(why.to_string().contains("the store is down"), "{why}");
                ctx.pulse_downstream(call()).await
            }
        }
        let mut project = serde_json::to_value(shaped("File", json!({ "out": { "storedWhole": "String" }, "unread": "never" }), "File")).unwrap();
        project["nodes"][0]["outputs"].as_array_mut().unwrap().push(json!({ "name": "unread", "portType": "String", "required": false }));
        let project: Arc<ProjectDefinition> = Arc::new(serde_json::from_value(project).unwrap());
        let run_id = weft_core::new_run_id();
        let journal = Arc::new(MemJournal::default());
        journal.seed(&birth_kicking(&project, run_id, &["heavy"], pausing_at_once()));
        let storage = crate::storage::FakeWorkerStorage::new();
        storage.fail_next_put("the store is down");
        let clients = crate::context::EngineClients { storage: storage.clone(), ..clients(journal.clone()) };
        let cat = catalog(vec![("Heavy", Box::new(SendsAgain)), ("Sink", Box::new(Takes))]);
        let outcome = run_checked(project, cat, run_id, journal.clone(), clients, CancellationFlag::new_arc(), None).await.expect("it drives");
        let events = journal.events_of(run_id);
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?} {events:?}");
        assert_eq!(emitted(&events).len(), 1);
        let left_out = events.iter().filter(|e| matches!(e, RunEvent::OutputWeighed { port, weight, .. } if port == "unread" && weight.left_out));
        assert_eq!(left_out.count(), 1, "{events:?}");
    }

    /// A worker that died after storing the file and before the emission
    /// went out: the next one's body sends the same text, and finds the
    /// file already there.
    #[tokio::test]
    async fn a_file_stored_before_a_worker_died_is_found_again() {
        let project = Arc::new(shaped("File", json!({ "out": { "storedWhole": "String" } }), "File"));
        let run_id = weft_core::new_run_id();
        let storage = crate::storage::FakeWorkerStorage::new();
        for _ in 0..2 {
            // Its record starts over: nothing of the first drive was kept.
            let journal = Arc::new(MemJournal::default());
            journal.seed(&birth_kicking(&project, run_id, &["heavy"], pausing_at_once()));
            let cat = catalog(vec![("Heavy", Box::new(Sends(vec![json!("same")]))), ("Sink", Box::new(Takes))]);
            let clients = crate::context::EngineClients { storage: storage.clone(), ..clients(journal.clone()) };
            run_checked(project.clone(), cat, run_id, journal, clients, CancellationFlag::new_arc(), None).await.expect("it drives");
        }
        assert_eq!(storage.stored().len(), 1);
    }

    /// Fills `{{host}}` in its template with its input.
    struct Fill;
    test_manifest!(Fill, "Fill");
    #[async_trait]
    impl Node for Fill {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let (template, host): (String, String) = (ctx.inputs.get("template")?, ctx.inputs.get("host")?);
            ctx.pulse_downstream(NodeOutput::new().set("out", json!(template.replace("{{host}}", &host)))).await
        }
    }

    /// Answers the one program it holds.
    struct OneProgram(ProjectDefinition);
    #[async_trait]
    impl crate::context::ProjectClient for OneProgram {
        async fn fetch_definition(&self, _: uuid::Uuid, _: &str) -> anyhow::Result<Option<ProjectDefinition>> {
            Ok(Some(self.0.clone()))
        }
    }

    /// An address the program builds from a template lists no host: the
    /// worker loads the program its build wrote, and the run fills it.
    #[tokio::test]
    async fn a_program_with_an_address_template_loads_and_runs() {
        let mut fill = super::engine_test_rig::node_json("fill", "Fill", &[("template", "String"), ("host", "String")], &[("out", "String")]);
        fill["portLiterals"] = json!({ "template": "http://{{host}}:8000/api", "host": "nas" });
        let mut program: ProjectDefinition =
            serde_json::from_value(json!({ "id": uuid::Uuid::new_v4(), "nodes": [fill], "edges": [], "groups": [] })).unwrap();
        program.open_written_hosts();
        let clients = crate::context::EngineClients {
            project: Arc::new(OneProgram(program.clone())),
            ..super::engine_test_rig::clients(Arc::new(super::engine_test_rig::MemJournal::default()))
        };
        let plans = crate::plan::Plans::new(program.id, "t1".into(), Box::leak(Box::default()));
        let loaded = plans.project(&clients, "v1").await.unwrap_or_else(|_| panic!("the worker loads it"));
        let (outcome, events) = drive((*loaded).clone(), catalog(vec![("Fill", Box::new(Fill))]), &["fill"]).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        assert!(events.iter().any(|e| format!("{e:?}").contains("http://nas:8000/api")), "{events:?}");
    }

    /// Emits `first` (a String, as declared), then a NUMBER on `out`,
    /// which is declared String: the second call fails, and the node
    /// returns that error.
    struct Mistyped;
    test_manifest!(Mistyped, "Mistyped");
    #[async_trait]
    impl Node for Mistyped {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("first", json!("kept"))).await?;
            ctx.pulse_downstream(NodeOutput::new().set("out", json!(42))).await
        }
    }

    fn two_port_project() -> ProjectDefinition {
        serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "nodes": [
                {"id": "heavy", "nodeType": "Mistyped", "label": null, "config": null, "position": {"x": 0.0, "y": 0.0},
                 "inputs": [],
                 "outputs": [{"name": "first", "portType": "String", "required": false}, {"name": "out", "portType": "String", "required": false}],
                 "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []},
                {"id": "sink", "nodeType": "Sink", "label": null, "config": null, "position": {"x": 1.0, "y": 0.0},
                 "inputs": [{"name": "in", "portType": "String", "required": true}], "outputs": [],
                 "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []},
                {"id": "reader", "nodeType": "Sink", "label": null, "config": null, "position": {"x": 1.0, "y": 1.0},
                 "inputs": [{"name": "in", "portType": "String", "required": true}], "outputs": [],
                 "features": {}, "scope": [], "groupBoundary": null, "requiresInfra": false, "images": []}
            ],
            "edges": [
                {"id": "e", "source": "heavy", "target": "sink", "sourceHandle": "out", "targetHandle": "in"},
                {"id": "f", "source": "heavy", "target": "reader", "sourceHandle": "first", "targetHandle": "in"}
            ],
            "groups": []
        }))
        .unwrap()
    }

    /// A value the port's declared type does not accept fails the
    /// send, and the node with it: what the firing sent before stays
    /// sent (`reader` runs on `first`), the refused port and every
    /// other unmentioned one close (`sink` skips), and the run ends
    /// failed naming the port. Closing the port quietly and marking
    /// the node completed used to leave a caller with no answer and
    /// no error.
    #[tokio::test]
    async fn a_value_the_declared_type_refuses_fails_the_node_and_keeps_what_was_sent() {
        let cat = catalog(vec![("Mistyped", Box::new(Mistyped)), ("Sink", Box::new(Sink))]);
        let (outcome, events) = drive(two_port_project(), cat, &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Failed { .. }), "{outcome:?}");
        let error = events.iter().find_map(|e| match e {
            RunEvent::NodeFailed { node_id, error, .. } if node_id == "heavy" => Some(error.clone()),
            _ => None,
        }).expect("the emitting node failed");
        assert!(error.contains("port 'out'") && error.contains("does not accept") && error.contains("got Number"), "{error}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::PortEmitted { node_id, port, .. } if node_id == "heavy" && port == "first")), "{events:?}");
        assert!(!events.iter().any(|e| matches!(e, RunEvent::PortEmitted { node_id, port, .. } if node_id == "heavy" && port == "out")), "{events:?}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::NodeCompleted { node_id, .. } if node_id == "reader")), "what was sent stays sent: {events:?}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::NodeSkipped { node_id, .. } if node_id == "sink")), "{events:?}");
    }

    /// Emits a Number on `out` (declared String), catches the refusal,
    /// and emits a String on the SAME port.
    struct Recovers;
    test_manifest!(Recovers, "Recovers");
    #[async_trait]
    impl Node for Recovers {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let refused = ctx
                .pulse_downstream(NodeOutput::new().set("out", json!(42)))
                .await
                .expect_err("a Number on a String port is refused");
            assert!(refused.to_string().contains("does not accept"), "{refused}");
            ctx.pulse_downstream(NodeOutput::new().set("out", json!("second try"))).await
        }
    }

    /// The refused send leaves the port OPEN, so a node that catches
    /// the error can try again and be believed. This is why the type
    /// check runs before the port is claimed: claim it first and the
    /// retry comes back "touched twice", which is a lie about what the
    /// node did and takes away the only way it had to recover.
    ///
    /// The run completes. A value its declared type refuses does not
    /// travel, and that is the whole of the consequence when the node
    /// handles it.
    #[tokio::test]
    async fn a_node_that_catches_a_refused_send_can_use_the_port_again() {
        let cat = catalog(vec![("Recovers", Box::new(Recovers)), ("Sink", Box::new(Sink))]);
        let mut project = two_port_project();
        project.nodes[0].node_type = "Recovers".to_string();
        let (outcome, events) = drive(project, cat, &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
        let emitted: Vec<&RunEvent> = events
            .iter()
            .filter(|e| matches!(e, RunEvent::PortEmitted { node_id, port, .. } if node_id == "heavy" && port == "out"))
            .collect();
        assert_eq!(emitted.len(), 1, "only the value that fit was ever sent: {events:?}");
        assert!(
            matches!(emitted[0], RunEvent::PortEmitted { value, .. } if value.as_ref() == &json!("second try")),
            "{:?}",
            emitted[0]
        );
        assert!(events.iter().any(|e| matches!(e, RunEvent::NodeCompleted { node_id, .. } if node_id == "heavy")), "{events:?}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::NodeCompleted { node_id, .. } if node_id == "sink")), "the retry reached the consumer: {events:?}");
        assert!(!events.iter().any(|e| matches!(e, RunEvent::NodeFailed { node_id, .. } if node_id == "heavy")), "{events:?}");
    }

    #[tokio::test]
    async fn a_value_at_the_cap_travels() {
        let (outcome, _) = drive(project(), nodes(Heavy { bytes: weft_core::storage::MAX_WIRE_VALUE_BYTES - 2 }), &["heavy"]).await;
        assert!(matches!(outcome, RunOutcome::Completed), "{outcome:?}");
    }
