    //! Layer 3: a signal an instance's run registers, as a trigger's setup
    //! or as a wait, reaches the dispatcher with the hosts the program's
    //! author wrote on the node, the infra the node was handed the address
    //! of included. The owner's run notes none.

    use super::*;
    use super::engine_test_rig::{birth_kicking, catalog, clients, drive_on, pausing_at_once, test_manifest, wait_once, MemJournal};
    use std::sync::Mutex as StdMutex;
    use async_trait::async_trait;
    use serde_json::json;
    use weft_core::context::Phase;
    use weft_core::error::WeftResult;
    use weft_core::infra::{EndpointAddress, InfraHandle};
    use weft_core::instance::InstanceId;
    use weft_core::node::Node;
    use weft_core::{ProjectDefinition, RunContext};
    use weft_journal::RunEvent;
    use weft_task_wire::tasks::{DedupOutcome, NewTask, TaskOutcome, TaskStatus};

    /// A trigger that polls the feed its field names and tells it where the
    /// infra it is handed is, and that waits on the same poll as it runs.
    struct Feed;
    test_manifest!(Feed, "Feed");
    impl Feed {
        async fn poll(ctx: &RunContext) -> WeftResult<weft_core::signal::PollEndpoint> {
            let infra = ctx.endpoint_of(&InfraHandle::new("svc", "api", None)).await?;
            Ok(weft_core::signal::PollEndpoint {
                url: ctx.inputs.get("feed")?,
                method: weft_core::signal::PollMethod::Post,
                body: Some(json!({ "tell": infra.url() })),
                interval_secs: 60,
                access: Some(weft_core::primitive::AccessRef { id: "a1".into(), service: "feeds".into(), required_values: Vec::new() }),
                ..Default::default()
            })
        }
    }
    #[async_trait]
    impl Node for Feed {
        async fn setup_trigger(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.register_signal(Self::poll(&ctx).await?).await
        }
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            wait_once(&ctx, Self::poll(&ctx).await?).await.map(|_| ())
        }
    }

    /// Keeps the payload of each registration.
    #[derive(Default)]
    struct Registered(StdMutex<Vec<weft_task_wire::RegisterSignalPayload>>);
    #[async_trait]
    impl weft_task_wire::TaskStoreClient for Registered {
        async fn enqueue_dedup(&self, task: NewTask) -> anyhow::Result<DedupOutcome> {
            self.0.lock().unwrap().push(serde_json::from_value(task.payload)?);
            Ok(DedupOutcome::Inserted(uuid::Uuid::new_v4()))
        }
        async fn wait_for_terminal(&self, _: uuid::Uuid, _: std::time::Duration) -> anyhow::Result<TaskOutcome> {
            let result = match self.0.lock().unwrap().last().expect("a registration").is_resume {
                true => json!({ "kind": "registered", "token": "wait" }),
                false => json!({ "kind": "captured", "node_id": "feed" }),
            };
            Ok(TaskOutcome { status: TaskStatus::Complete, result: Some(result), error: None })
        }
    }

    /// Infra that answers at one address.
    struct At(String);
    #[async_trait]
    impl weft_task_wire::InfraReader for At {
        async fn endpoint_address(&self, _: RunId, _: Option<&InstanceId>, _: &InfraHandle) -> anyhow::Result<Option<EndpointAddress>> {
            Ok(Some(EndpointAddress { url: format!("http://{}", self.0), public_url: None }))
        }
        async fn baked_outputs(
            &self,
            _: RunId,
            _: Option<&InstanceId>,
            _: &str,
            _: Option<&InstanceId>,
        ) -> anyhow::Result<std::collections::BTreeMap<String, serde_json::Value>> {
            Ok(Default::default())
        }
    }

    #[tokio::test]
    async fn an_instances_run_registers_its_signals_with_the_hosts_the_author_wrote() {
        let project: ProjectDefinition = serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(), "edges": [],
            "nodes": [
                { "id": "svc", "nodeType": "Svc", "position": { "x": 0, "y": 0 }, "inputs": [], "outputs": [], "requiresInfra": true },
                {
                    "id": "feed", "nodeType": "Feed", "position": { "x": 0, "y": 0 }, "outputs": [], "features": { "isTrigger": true },
                    "inputs": [{ "name": "feed", "portType": "String", "required": true }],
                    "portLiterals": { "feed": "http://10.0.0.5:8080/feed" }
                }
            ]
        }))
        .expect("project");
        let infra = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let infra_at = infra.local_addr().unwrap().to_string();
        for (phase, by) in [(Phase::TriggerSetup, Some("ada")), (Phase::Fire, Some("ada")), (Phase::Fire, None)] {
            let run_id = weft_core::new_run_id();
            let mut rows = birth_kicking(&project, run_id, &["feed"], pausing_at_once());
            let RunEvent::RunStarted { instance, phase: started, .. } = &mut rows[0] else { unreachable!("a birth starts the run") };
            *instance = by.map(|id| InstanceId::new(id).unwrap());
            *started = phase;
            // A fired trigger runs its body.
            let RunEvent::NodeKicked { firing, .. } = &mut rows[1] else { unreachable!("then its kick") };
            *firing = matches!(phase, Phase::Fire);
            let journal = Arc::new(MemJournal::default());
            journal.seed(&rows);
            let registered = Arc::new(Registered::default());
            let mut clients = clients(journal.clone());
            clients.tasks = registered.clone();
            clients.infra = Arc::new(At(infra_at.clone()));
            drive_on(Arc::new(project.clone()), catalog(vec![("Feed", Box::new(Feed))]), run_id, journal, clients, CancellationFlag::new_arc(), None)
                .await
                .expect("the run is driven");

            let registered = registered.0.lock().unwrap();
            assert_eq!(registered.len(), 1, "{phase:?}");
            assert_eq!(registered[0].is_resume, matches!(phase, Phase::Fire));
            let mut hosts: Vec<String> = registered[0].spec.written_hosts.iter().map(ToString::to_string).collect();
            hosts.sort();
            let wrote = if by.is_some() { vec!["10.0.0.5:8080".to_string(), infra_at.clone()] } else { Vec::new() };
            assert_eq!(hosts, wrote, "{phase:?} by {by:?}");
        }
    }
