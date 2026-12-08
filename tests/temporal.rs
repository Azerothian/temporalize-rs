//! Against a real Temporal server. Reads `TEMPORAL_ADDRESS` and
//! `TEMPORAL_NAMESPACE`; skipped (with a note) without the address.
//!
//! ```text
//! TEMPORAL_ADDRESS=localhost:7233 TEMPORAL_NAMESPACE=default cargo test --test temporal
//! ```
#![cfg(feature = "temporal")]

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use ormize::{describe, Models};
use sea_orm::{ConnectOptions, Database};
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::Value;
use temporalio_client::errors::WorkflowGetResultError;
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions};
use temporalio_client::{
    UntypedWorkflow, WorkflowFetchHistoryOptions, WorkflowGetResultOptions, WorkflowStartOptions,
};
use temporalio_common::data_converters::RawValue;
use temporalio_common::protos::temporal::api::common::v1::Payload;
use temporalio_common::UntypedActivity;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{ActivityOptions, Runtime, Worker, WorkerOptions};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};
use temporalio_workflow::workflow_interceptors::{
    CancellableWorkflowOutboundFuture, ScheduleActivityInput, ScheduleActivityResult,
    WorkflowInterceptor, WorkflowInterceptorConstructor, WorkflowInterceptorContext, WorkflowNext,
};
use temporalize::temporal::{register, ClientError, CountWorkflow, ModelProxy, TemporalizeClient};
use temporalize::{
    handler, ActivityConfig, ErrorType, Failure, Function, Op, Options, Origin, Request,
    Temporalize,
};

fn json_payload(value: &Value) -> Payload {
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("encoding".to_owned(), b"json/plain".to_vec());
    Payload {
        metadata,
        data: serde_json::to_vec(value).unwrap(),
        ..Default::default()
    }
}

/// Minimal workflow interceptor mirroring `manageware-workflows`'s `RunCarrier`:
/// stamps `mw-run-scope` onto outbound activity headers for `untypedHeaderCallWorkflow`.
struct StampScopeInterceptor {
    stamp: bool,
}

impl WorkflowInterceptor for StampScopeInterceptor {
    fn schedule_activity(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: ScheduleActivityInput,
        next: WorkflowNext<
            'static,
            ScheduleActivityInput,
            CancellableWorkflowOutboundFuture<ScheduleActivityResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<ScheduleActivityResult> {
        if self.stamp {
            input.headers_mut().insert(
                "mw-run-scope".to_owned(),
                json_payload(&json!("company-42")),
            );
        }
        next.run(input)
    }
}

/// Simulates a workflow engine calling a per-model activity (`order-item.create`)
/// by name with no `model` or `context` in the JSON args, carrying run identity
/// in Temporal activity headers stamped by an interceptor instead.
#[workflow]
pub struct UntypedHeaderCallWorkflow {
    item_queue: String,
    sku: String,
}

#[workflow_methods]
impl UntypedHeaderCallWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: (String, String)) -> Self {
        Self {
            item_queue: input.0,
            sku: input.1,
        }
    }

    #[run(name = "untypedHeaderCallWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
        let (queue, sku) = ctx.state(|s| (s.item_queue.clone(), s.sku.clone()));
        let arg = RawValue::new(vec![json_payload(&json!({ "input": { "sku": sku } }))]);
        let mut opts = ActivityOptions::start_to_close_timeout(Duration::from_secs(10));
        opts.task_queue = Some(queue);
        let raw = ctx
            .execute_activity(
                UntypedActivity::new("order-item.create".to_owned()),
                arg,
                opts,
            )
            .await?;
        let out: Value = serde_json::from_slice(&raw.payloads[0].data).unwrap();
        Ok(out)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AddNotes {
    note_queue: String,
    item_queue: String,
    context: Value,
    texts: Vec<String>,
}

/// An app workflow: the caller's context, carried in the workflow input,
/// rides every activity it schedules across two separate model queues
/// (`note.*` on `note_queue` and `order-item.*` on `item_queue`).
#[workflow]
pub struct AddNotesWorkflow {
    input: AddNotes,
}

#[workflow_methods]
impl AddNotesWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: AddNotes) -> Self {
        Self { input }
    }

    #[run(name = "addNotesWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
        let input = ctx.state(|s| s.input.clone());
        let notes = ModelProxy::new("Note", input.context.clone()).on_queue(input.note_queue);
        let items = ModelProxy::new("OrderItem", input.context).on_queue(input.item_queue);
        for text in input.texts {
            notes.create(ctx, json!({ "text": text })).await?;
            items.create(ctx, json!({ "sku": text })).await?;
        }
        let note_count = notes.run(ctx, Op::Count, notes.request()).await?;
        let item_count = items.run(ctx, Op::Count, items.request()).await?;
        Ok(json!({ "notes": note_count, "items": item_count }))
    }
}

mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "notes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub text: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod order_item {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "order_items")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub sku: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

fn env() -> Option<(String, String)> {
    match std::env::var("TEMPORAL_ADDRESS") {
        Ok(a) if !a.is_empty() => Some((
            a,
            std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        )),
        _ => {
            eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
            None
        }
    }
}

fn unique() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("{nanos:x}")
}

#[tokio::test(flavor = "multi_thread")]
async fn operations_run_as_workflows_on_the_models_queue() {
    let Some((address, namespace)) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(note::Entity)
        .register(order_item::Entity)
        .apply(&db)
        .await
        .unwrap();
    let registry = Arc::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .model(describe::<order_item::Entity>("OrderItem"))
            .registry()
            .unwrap(),
    );
    let prefix = format!("tz-{}", unique());
    let origins: Arc<std::sync::Mutex<Vec<Origin>>> = Default::default();
    let log = origins.clone();
    let engine = Temporalize::new(
        registry,
        ormize::adapter::sea_orm::pool(db),
        Options::default()
            .queue_prefix(prefix.clone())
            // parton's hook: sees where each call came from, refuses a
            // context it does not trust
            .validate(move |mut v| {
                log.lock().unwrap().push(v.origin.clone());
                async move {
                    if v.request.context.get("forged").is_some() {
                        return Err(Failure::caller(ErrorType::Forbidden, "untrusted context"));
                    }
                    // When a workflow engine stamps verified headers and omits
                    // context in the payload, derive context from Origin::headers.
                    if v.request.context.is_null() {
                        if let Some(scope) = v.origin.headers.get("mw-run-scope") {
                            v.request.context = json!({ "scope": scope });
                        }
                    }
                    Ok(v.request)
                }
            }),
    );
    let queue = engine.queue_map().queue_for("Note").unwrap().to_string();
    // a function on the note worker's queue: two notes in one call
    let engine = Arc::new(
        engine
            .function(
                Function::write(
                    "notes.add_pair",
                    handler(|cx, input| {
                        Box::pin(async move {
                            for suffix in ["1", "2"] {
                                let text =
                                    format!("{}{suffix}", input["text"].as_str().unwrap_or(""));
                                cx.run(
                                    Op::Create,
                                    Request::new("Note", Value::Null)
                                        .input(json!({ "text": text })),
                                )
                                .await?;
                            }
                            cx.run(Op::Count, Request::new("Note", Value::Null)).await
                        })
                    }),
                )
                .on_queue(queue.clone()),
            )
            .unwrap(),
    );
    let item_queue = engine
        .queue_map()
        .queue_for("OrderItem")
        .unwrap()
        .to_string();
    assert_ne!(queue, item_queue);

    let url = temporalio_client::Url::from_str(&format!("http://{address}")).unwrap();
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .unwrap();
    let client = Client::new(connection, ClientOptions::new(namespace).build()).unwrap();

    // One worker per model queue; each worker is !Send and runs on a blocking thread.
    let runtime = Arc::new(Runtime::from_current_tokio(Default::default()).unwrap());
    let (stop_note, stopped_note) = tokio::sync::oneshot::channel::<()>();
    let (stop_item, stopped_item) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::runtime::Handle::current();

    let note_worker = {
        let runtime = runtime.clone();
        let worker_client = client.clone();
        let worker_engine = engine.clone();
        let worker_queue = queue.clone();
        let handle = handle.clone();
        tokio::task::spawn_blocking(move || {
            handle.block_on(async move {
                let mut opts = WorkerOptions::new(worker_queue.as_str()).build();
                register(&mut opts, worker_engine, &worker_queue, false).unwrap();
                opts.register_workflow::<AddNotesWorkflow>().unwrap();
                opts.register_workflow::<UntypedHeaderCallWorkflow>()
                    .unwrap();
                opts.register_workflow_interceptors(vec![WorkflowInterceptorConstructor::new(
                    |view: &WorkflowContextView| StampScopeInterceptor {
                        stamp: view.workflow_type() == "untypedHeaderCallWorkflow",
                    },
                )]);
                let w = Worker::new(&runtime, worker_client, opts).unwrap();
                w.run_until(async {
                    let _ = stopped_note.await;
                })
                .await
                .unwrap();
            })
        })
    };
    let item_worker = {
        let runtime = runtime.clone();
        let worker_client = client.clone();
        let worker_engine = engine.clone();
        let worker_queue = item_queue.clone();
        tokio::task::spawn_blocking(move || {
            handle.block_on(async move {
                let mut opts = WorkerOptions::new(worker_queue.as_str()).build();
                register(&mut opts, worker_engine, &worker_queue, false).unwrap();
                let w = Worker::new(&runtime, worker_client, opts).unwrap();
                w.run_until(async {
                    let _ = stopped_item.await;
                })
                .await
                .unwrap();
            })
        })
    };

    let t = TemporalizeClient::new(client.clone(), engine.queue_map().clone());
    let ctx = json!({ "user": { "id": 1 } });
    let run = |op, req| {
        let t = t.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(30), t.run(op, req, None))
                .await
                .expect("the workflow finished")
        }
    };

    let created = run(
        Op::Create,
        Request::new("Note", ctx.clone()).input(json!({"text": "hi"})),
    )
    .await
    .unwrap();
    assert_eq!(created[0]["text"], "hi");
    let all = run(Op::FindAll, Request::new("Note", ctx.clone()))
        .await
        .unwrap();
    assert_eq!(all["total"], json!(1));

    // a caller error fails at once (non-retryable) and keeps its type
    let bad = run(
        Op::Count,
        Request::new("Note", ctx.clone()).where_(json!({"text": {"col": "id"}})),
    )
    .await
    .unwrap_err();
    // the kind comes from the failure's type; the message is the guard's
    assert_eq!(bad.kind, Some(ErrorType::Forbidden), "{bad:?}");
    assert!(
        bad.message
            .starts_with("temporalize: Unknown or not permitted filter operator"),
        "{bad:?}"
    );
    let no_ctx = run(Op::Count, Request::new("Note", serde_json::Value::Null))
        .await
        .unwrap_err();
    assert_eq!(no_ctx.kind, Some(ErrorType::ContextMissing), "{no_ctx:?}");

    // the generic workflow runs its activity with the request's options
    let timed = run(
        Op::Count,
        Request::new("Note", ctx.clone())
            .activity_options(ActivityConfig::start_to_close(Duration::from_secs(10))),
    )
    .await
    .unwrap();
    assert_eq!(timed, json!(1));
    let soon: ActivityConfig =
        serde_json::from_value(json!({"startToCloseTimeout": "soon"})).unwrap();
    let refused = run(
        Op::Count,
        Request::new("Note", ctx.clone()).activity_options(soon.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.kind, Some(ErrorType::Validation), "{refused:?}");
    // started without the client's check, the workflow itself refuses them
    let handle = client
        .start_workflow(
            CountWorkflow::run,
            Request::new("Note", ctx.clone()).activity_options(soon),
            WorkflowStartOptions::new(queue.as_str(), format!("{prefix}-soon").as_str()).build(),
        )
        .await
        .unwrap();
    match handle
        .get_result(WorkflowGetResultOptions::default())
        .await
        .unwrap_err()
    {
        WorkflowGetResultError::Failed(f) => assert_eq!(
            ClientError::from_failure(&f).kind,
            Some(ErrorType::Validation)
        ),
        other => panic!("{other:?}"),
    }

    // an app workflow passes the caller's context across two separate model queues
    let add = |context: Value, id: String| {
        let client = client.clone();
        let queue = queue.clone();
        let item_queue = item_queue.clone();
        async move {
            let handle = client
                .start_workflow(
                    AddNotesWorkflow::run,
                    AddNotes {
                        note_queue: queue.clone(),
                        item_queue,
                        context,
                        texts: vec!["a".into(), "b".into()],
                    },
                    WorkflowStartOptions::new(queue.as_str(), id.as_str()).build(),
                )
                .await
                .unwrap();
            tokio::time::timeout(
                Duration::from_secs(30),
                handle.get_result(WorkflowGetResultOptions::default()),
            )
            .await
            .expect("the workflow finished")
        }
    };
    let wf_id = format!("{prefix}-add");
    let counts = add(ctx.clone(), wf_id.clone()).await.unwrap();
    assert_eq!(counts, json!({ "notes": 3, "items": 2 }));
    {
        let seen = origins.lock().unwrap();
        let from_app: Vec<&Origin> = seen
            .iter()
            .filter(|o| o.workflow_id.as_deref() == Some(wf_id.as_str()))
            .collect();
        // 2 note.create + 2 order-item.create + 1 note.count + 1 order-item.count
        assert_eq!(from_app.len(), 6, "{seen:?}");
        let note_calls: Vec<&Origin> = from_app
            .iter()
            .copied()
            .filter(|o| o.queue.as_deref() == Some(queue.as_str()))
            .collect();
        let item_calls: Vec<&Origin> = from_app
            .iter()
            .copied()
            .filter(|o| o.queue.as_deref() == Some(item_queue.as_str()))
            .collect();
        assert_eq!(note_calls.len(), 3, "{note_calls:?}");
        assert_eq!(item_calls.len(), 3, "{item_calls:?}");
        assert!(note_calls.iter().all(|o| {
            o.workflow_type.as_deref() == Some("addNotesWorkflow")
                && o.activity_type
                    .as_deref()
                    .is_some_and(|a| a.starts_with("note."))
        }));
        assert!(item_calls.iter().all(|o| {
            o.workflow_type.as_deref() == Some("addNotesWorkflow")
                && o.activity_type
                    .as_deref()
                    .is_some_and(|a| a.starts_with("order-item."))
        }));
    }
    // a whole mutation, as a plugin hands one off
    let m = run(
        Op::Mutate,
        Request::new("Note", ctx.clone()).mutation(ormize::write::MutationArgs {
            create: vec![json!({"text": "m"})],
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(m[0]["text"], "m");

    // a function runs as its own activity (functionWorkflow) on its queue
    let before = run(Op::Count, Request::new("Note", ctx.clone()))
        .await
        .unwrap();
    let after = run(
        Op::Function,
        Request::function("notes.add_pair", ctx.clone()).input(json!({"text": "fn"})),
    )
    .await
    .unwrap();
    assert_eq!(after, json!(before.as_u64().unwrap() + 2));
    let unknown = run(
        Op::Function,
        Request::function("notes.nothing", ctx.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(unknown.kind, Some(ErrorType::UnknownMethod), "{unknown:?}");

    // calling `order-item.create` by name with no `model` or `context` in the
    // payload infers `OrderItem` from the activity name and derives `context`
    // from `Origin::headers`
    let untyped_id = format!("{prefix}-untyped");
    let untyped_handle = client
        .start_workflow(
            UntypedHeaderCallWorkflow::run,
            (item_queue.clone(), "header-sku".to_owned()),
            WorkflowStartOptions::new(queue.as_str(), untyped_id.as_str()).build(),
        )
        .await
        .unwrap();
    let untyped_out = tokio::time::timeout(
        Duration::from_secs(30),
        untyped_handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("untyped header call finished")
    .unwrap();
    assert_eq!(untyped_out[0]["sku"], "header-sku");
    {
        let seen = origins.lock().unwrap();
        let hdr_origin = seen
            .iter()
            .find(|o| o.workflow_id.as_deref() == Some(untyped_id.as_str()))
            .expect("origin recorded for untyped call");
        assert_eq!(
            hdr_origin.activity_type.as_deref(),
            Some("order-item.create")
        );
        assert_eq!(hdr_origin.queue.as_deref(), Some(item_queue.as_str()));
        assert_eq!(
            hdr_origin.headers.get("mw-run-scope"),
            Some(&json!("company-42"))
        );
    }

    // the hook refuses an untrusted context, and the workflow fails with it
    let refused = add(json!({"forged": true}), format!("{prefix}-forged"))
        .await
        .unwrap_err();
    assert!(
        format!("{refused:?}").contains("TemporalizeForbidden"),
        "{refused:?}"
    );

    let _ = stop_note.send(());
    let _ = stop_item.send(());
    tokio::time::timeout(Duration::from_secs(30), note_worker)
        .await
        .expect("the note worker stopped")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), item_worker)
        .await
        .expect("the item worker stopped")
        .unwrap();
}

/// A worker that polls `queue` with what `setup` registers, on a blocking
/// thread; stopped by the returned sender.
fn spawn_worker(
    runtime: Arc<Runtime>,
    client: Client,
    queue: String,
    identity: String,
    setup: impl FnOnce(&mut WorkerOptions) + Send + 'static,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        handle.block_on(async move {
            let mut opts = WorkerOptions::new(queue.as_str())
                .client_identity_override(identity)
                .build();
            setup(&mut opts);
            let w = Worker::new(&runtime, client, opts).unwrap();
            w.run_until(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        })
    });
    (stop, task)
}

/// Workflows on a queue of their own (`<prefix>.wf`), polled by a worker
/// that registers only the workflows; the `Note` and `OrderItem` activities
/// and a function each on their own queue, polled by activity-only
/// workers. Each activity runs on its own queue (the worker's queue, and
/// the worker identity in the history), the workflow on `wf`.
#[tokio::test(flavor = "multi_thread")]
async fn workflows_on_a_queue_of_their_own_and_activities_on_theirs() {
    let Some((address, namespace)) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(note::Entity)
        .register(order_item::Entity)
        .apply(&db)
        .await
        .unwrap();
    let registry = Arc::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .model(describe::<order_item::Entity>("OrderItem"))
            .registry()
            .unwrap(),
    );
    let prefix = format!("tzq-{}", unique());
    let wf_queue = format!("{prefix}.wf");
    let origins: Arc<std::sync::Mutex<Vec<Origin>>> = Default::default();
    let log = origins.clone();
    let engine = Temporalize::new(
        registry,
        ormize::adapter::sea_orm::pool(db),
        Options::default()
            .queue_prefix(prefix.clone())
            .workflow_queue(wf_queue.clone())
            .validate(move |v| {
                log.lock().unwrap().push(v.origin.clone());
                async move { Ok(v.request) }
            }),
    )
    .function(Function::write(
        "notes.add_two",
        handler(|cx, input| {
            Box::pin(async move {
                for n in ["1", "2"] {
                    let text = format!("{}{n}", input["text"].as_str().unwrap_or(""));
                    cx.run(
                        Op::Create,
                        Request::new("Note", Value::Null).input(json!({ "text": text })),
                    )
                    .await?;
                }
                cx.run(Op::Count, Request::new("Note", Value::Null)).await
            })
        }),
    ))
    .unwrap();
    let engine = Arc::new(engine);
    let map = engine.queue_map().clone();
    let note_queue = map.queue_for("Note").unwrap().to_string();
    let item_queue = map.queue_for("OrderItem").unwrap().to_string();
    let fn_queue = map.queue_for_function("notes.add_two").unwrap().to_string();
    assert_eq!(map.workflow_queue.as_deref(), Some(wf_queue.as_str()));
    assert_eq!(fn_queue, format!("{prefix}.functions"));
    let mut distinct = vec![&wf_queue, &note_queue, &item_queue, &fn_queue];
    distinct.dedup();
    assert_eq!(distinct.len(), 4);

    let url = temporalio_client::Url::from_str(&format!("http://{address}")).unwrap();
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .unwrap();
    let client = Client::new(connection, ClientOptions::new(namespace).build()).unwrap();
    let runtime = Arc::new(Runtime::from_current_tokio(Default::default()).unwrap());

    // the workflow worker: workflows only, no activities
    let (stop_wf, wf_task) = spawn_worker(
        runtime.clone(),
        client.clone(),
        wf_queue.clone(),
        format!("{prefix}-wf-worker"),
        |o| temporalize::temporal::register_workflows(o).unwrap(),
    );
    // the activity workers: activities only
    let mut workers = vec![(stop_wf, wf_task)];
    for q in [&note_queue, &item_queue, &fn_queue] {
        let e = engine.clone();
        let queue = q.clone();
        workers.push(spawn_worker(
            runtime.clone(),
            client.clone(),
            q.clone(),
            format!("{q}-worker"),
            move |o| {
                assert!(temporalize::temporal::register_activities(o, e, &queue) > 0);
            },
        ));
    }
    // a queue with nothing on it registers nothing
    {
        let mut o = WorkerOptions::new(wf_queue.as_str()).build();
        assert_eq!(
            temporalize::temporal::register_activities(&mut o, engine.clone(), &wf_queue),
            0
        );
    }

    // the client takes the workflow queue from the map
    let t = TemporalizeClient::new(client.clone(), map.clone());
    assert_eq!(t.workflow_queue_name(), Some(wf_queue.as_str()));
    let ctx = json!({ "user": { "id": 1 } });
    let run = |op, req, id: String| {
        let t = t.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(30), t.run(op, req, Some(id)))
                .await
                .expect("the workflow finished")
        }
    };
    let created = run(
        Op::Create,
        Request::new("Note", ctx.clone()).input(json!({ "text": "n" })),
        format!("{prefix}-note"),
    )
    .await
    .unwrap();
    assert_eq!(created[0]["text"], "n");
    let item = run(
        Op::Create,
        Request::new("OrderItem", ctx.clone()).input(json!({ "sku": "s" })),
        format!("{prefix}-item"),
    )
    .await
    .unwrap();
    assert_eq!(item[0]["sku"], "s");
    let counted = run(
        Op::Function,
        Request::function("notes.add_two", ctx.clone()).input(json!({ "text": "f" })),
        format!("{prefix}-fn"),
    )
    .await
    .unwrap();
    assert_eq!(counted, json!(3));

    // each activity ran on its own queue, scheduled by a workflow on `wf`
    for (id, queue, activity) in [
        (format!("{prefix}-note"), &note_queue, "note.create"),
        (format!("{prefix}-item"), &item_queue, "order-item.create"),
        (format!("{prefix}-fn"), &fn_queue, "notes.add_two"),
    ] {
        let seen: Vec<Origin> = origins
            .lock()
            .unwrap()
            .iter()
            .filter(|o| o.workflow_id.as_deref() == Some(id.as_str()))
            .cloned()
            .collect();
        assert_eq!(seen.len(), 1, "{id}: {seen:?}");
        assert_eq!(seen[0].queue.as_deref(), Some(queue.as_str()), "{id}");
        assert_eq!(seen[0].activity_type.as_deref(), Some(activity), "{id}");
        // the history: the workflow's task queue, the activity's, and the
        // worker that ran each
        let history = client
            .get_workflow_handle::<UntypedWorkflow>(id.as_str())
            .fetch_history(WorkflowFetchHistoryOptions::default())
            .into_events()
            .await
            .unwrap();
        let mut wf_tq = None;
        let mut act_tq = None;
        let mut act_identity = None;
        let mut wf_identity = None;
        for e in &history {
            use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
            match &e.attributes {
                Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) => {
                    wf_tq = a.task_queue.as_ref().map(|q| q.name.clone());
                }
                Some(Attributes::ActivityTaskScheduledEventAttributes(a)) => {
                    act_tq = a.task_queue.as_ref().map(|q| q.name.clone());
                }
                Some(Attributes::ActivityTaskStartedEventAttributes(a)) => {
                    act_identity = Some(a.identity.clone());
                }
                Some(Attributes::WorkflowTaskCompletedEventAttributes(a)) => {
                    wf_identity = Some(a.identity.clone());
                }
                _ => {}
            }
        }
        assert_eq!(wf_tq.as_deref(), Some(wf_queue.as_str()), "{id}");
        assert_eq!(act_tq.as_deref(), Some(queue.as_str()), "{id}");
        assert_eq!(act_identity, Some(format!("{queue}-worker")), "{id}");
        assert_eq!(wf_identity, Some(format!("{prefix}-wf-worker")), "{id}");
    }

    // without a workflow queue the client keeps the old behaviour (each
    // workflow on its activity's queue)
    let legacy = TemporalizeClient::new(client.clone(), {
        let mut m = map.clone();
        m.workflow_queue = None;
        m
    });
    assert_eq!(legacy.workflow_queue_name(), None);

    for (stop, task) in workers {
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the worker stopped")
            .unwrap();
    }
}

/// A bounded call ([`TemporalizeClient::call_timeout`]) no worker takes in
/// time fails with `Unavailable` within the timeout and never runs later,
/// even when the workers start afterwards: with no worker on the function's
/// queue (the activity's schedule-to-start), with no worker on the workflow
/// queue either (the execution timeout), and a function that would commit
/// after its activity timed out rolls back instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_no_worker_takes_in_time_fails_and_never_runs_later() {
    let Some((address, namespace)) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(note::Entity)
        .apply(&db)
        .await
        .unwrap();
    let registry = Arc::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .registry()
            .unwrap(),
    );
    let prefix = format!("tzt-{}", unique());
    let wf_queue = format!("{prefix}.wf");
    let engine = Temporalize::new(
        registry,
        ormize::adapter::sea_orm::pool(db),
        Options::default()
            .queue_prefix(prefix.clone())
            .workflow_queue(wf_queue.clone()),
    )
    .function(Function::write(
        "notes.add",
        handler(|cx, input| {
            Box::pin(async move {
                let out = cx
                    .run(
                        Op::Create,
                        Request::new("Note", Value::Null).input(json!({ "text": input["text"] })),
                    )
                    .await?;
                // past its deadline: the commit is refused
                if let Some(ms) = input["sleepMs"].as_u64() {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                Ok(out)
            })
        }),
    ))
    .unwrap();
    let engine = Arc::new(engine);
    let map = engine.queue_map().clone();
    let fn_queue = map.queue_for_function("notes.add").unwrap().to_string();
    let ctx = json!({ "user": { "id": 1 } });
    let notes = |text: &str| {
        let (engine, ctx, text) = (engine.clone(), ctx.clone(), text.to_string());
        async move {
            engine
                .run(
                    Op::Count,
                    &Request::new("Note", ctx).where_(json!({ "text": { "eq": text } })),
                )
                .await
                .unwrap()
        }
    };

    let url = temporalio_client::Url::from_str(&format!("http://{address}")).unwrap();
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .unwrap();
    let client = Client::new(connection, ClientOptions::new(namespace).build()).unwrap();
    let runtime = Arc::new(Runtime::from_current_tokio(Default::default()).unwrap());
    let timeout = Duration::from_secs(8);
    let t = TemporalizeClient::new(client.clone(), map.clone()).call_timeout(timeout);
    let call = |text: &str, sleep_ms: Option<u64>, id: String| {
        let t = t.clone();
        let req = Request::function("notes.add", ctx.clone())
            .input(json!({ "text": text, "sleepMs": sleep_ms }));
        async move {
            let started = std::time::Instant::now();
            let out =
                tokio::time::timeout(Duration::from_secs(30), t.run(Op::Function, req, Some(id)))
                    .await
                    .expect("the call ended");
            (out, started.elapsed())
        }
    };
    let status = |id: String| {
        let client = client.clone();
        async move {
            client
                .get_workflow_handle::<UntypedWorkflow>(id.as_str())
                .describe(Default::default())
                .await
                .unwrap()
                .status()
        }
    };

    // 1. nothing polls either queue: the execution timeout
    let id1 = format!("{prefix}-none");
    let (out, took) = call("none", None, id1.clone()).await;
    assert_eq!(out.unwrap_err(), ClientError::out_of_time());
    assert!(
        took >= timeout && took < timeout + Duration::from_secs(10),
        "{took:?}"
    );
    assert_eq!(
        status(id1).await,
        temporalio_client::WorkflowExecutionStatus::TimedOut
    );

    // 2. the workflows are polled, the function's queue is not: the
    // activity's schedule-to-start, inside the timeout
    let (stop_wf, wf_task) = spawn_worker(
        runtime.clone(),
        client.clone(),
        wf_queue.clone(),
        format!("{prefix}-wf-worker"),
        |o| temporalize::temporal::register_workflows(o).unwrap(),
    );
    let id2 = format!("{prefix}-no-fn");
    let (out, took) = call("no-fn", None, id2.clone()).await;
    let e = out.unwrap_err();
    assert_eq!(e.kind, Some(ErrorType::Unavailable), "{e:?}");
    assert_eq!(e, ClientError::out_of_time());
    assert!(!e.refused());
    assert!(took < timeout + Duration::from_secs(2), "{took:?}");
    assert_ne!(
        status(id2).await,
        temporalio_client::WorkflowExecutionStatus::Running
    );

    // a worker on the function's queue now: neither call runs late
    let e = engine.clone();
    let q = fn_queue.clone();
    let (stop_fn, fn_task) = spawn_worker(
        runtime.clone(),
        client.clone(),
        fn_queue.clone(),
        format!("{prefix}-fn-worker"),
        move |o| {
            assert!(temporalize::temporal::register_activities(o, e, &q) > 0);
        },
    );
    // a bounded call that a worker takes still works
    let (out, _) = call("ok", None, format!("{prefix}-ok")).await;
    assert_eq!(out.unwrap()[0]["text"], "ok");
    assert_eq!(notes("ok").await, json!(1));

    // 3. a function that finishes after its activity timed out: the caller
    // is told it ran out of time, and it rolled back
    let (out, _) = call("late", Some(7_000), format!("{prefix}-late")).await;
    assert_eq!(out.unwrap_err(), ClientError::out_of_time());

    // well past every deadline, with every worker up: nothing was written
    tokio::time::sleep(Duration::from_secs(10)).await;
    for text in ["none", "no-fn", "late"] {
        assert_eq!(notes(text).await, json!(0), "{text} never ran");
    }

    for (stop, task) in [(stop_wf, wf_task), (stop_fn, fn_task)] {
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the worker stopped")
            .unwrap();
    }
}

/// A function whose after-call hook runs far past the call's deadline:
/// the activity answers before its deadline (`RETURN_MARGIN`), so the
/// caller is told the call is done (it committed), never that it ran out
/// of time; the hook finishes in the background.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_after_hook_never_turns_a_committed_call_into_a_timeout() {
    let Some((address, namespace)) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(note::Entity)
        .apply(&db)
        .await
        .unwrap();
    let registry = Arc::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .registry()
            .unwrap(),
    );
    let prefix = format!("tzh-{}", unique());
    let wf_queue = format!("{prefix}.wf");
    let hooked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let h = hooked.clone();
    let engine = Temporalize::new(
        registry,
        ormize::adapter::sea_orm::pool(db),
        Options::default()
            .queue_prefix(prefix.clone())
            .workflow_queue(wf_queue.clone())
            .after(move |_| {
                let h = h.clone();
                async move {
                    // far past the 15 s call timeout
                    tokio::time::sleep(Duration::from_secs(25)).await;
                    h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }),
    )
    .function(Function::write(
        "notes.add",
        handler(|cx, input| {
            Box::pin(async move {
                cx.run(
                    Op::Create,
                    Request::new("Note", Value::Null).input(json!({ "text": input["text"] })),
                )
                .await
            })
        }),
    ))
    .unwrap();
    let engine = Arc::new(engine);
    let map = engine.queue_map().clone();
    let fn_queue = map.queue_for_function("notes.add").unwrap().to_string();
    let ctx = json!({ "user": { "id": 1 } });

    let url = temporalio_client::Url::from_str(&format!("http://{address}")).unwrap();
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .unwrap();
    let client = Client::new(connection, ClientOptions::new(namespace).build()).unwrap();
    let runtime = Arc::new(Runtime::from_current_tokio(Default::default()).unwrap());
    // long enough that the workers' start (they have only just been
    // spawned) never eats the commit's window
    let timeout = Duration::from_secs(15);
    let t = TemporalizeClient::new(client.clone(), map.clone()).call_timeout(timeout);
    let (stop_wf, wf_task) = spawn_worker(
        runtime.clone(),
        client.clone(),
        wf_queue.clone(),
        format!("{prefix}-wf-worker"),
        |o| temporalize::temporal::register_workflows(o).unwrap(),
    );
    let e = engine.clone();
    let q = fn_queue.clone();
    let (stop_fn, fn_task) = spawn_worker(
        runtime.clone(),
        client.clone(),
        fn_queue.clone(),
        format!("{prefix}-fn-worker"),
        move |o| {
            assert!(temporalize::temporal::register_activities(o, e, &q) > 0);
        },
    );

    let started = std::time::Instant::now();
    let out = tokio::time::timeout(
        Duration::from_secs(45),
        t.run(
            Op::Function,
            Request::function("notes.add", ctx.clone()).input(json!({ "text": "slow-hook" })),
            Some(format!("{prefix}-slow-hook")),
        ),
    )
    .await
    .expect("the call ended");
    let took = started.elapsed();
    assert_eq!(
        out.expect("done, not timed out")[0]["text"],
        "slow-hook",
        "the committed call is answered as done"
    );
    assert!(took < timeout, "answered within the call timeout: {took:?}");
    assert_eq!(hooked.load(std::sync::atomic::Ordering::SeqCst), 0);
    let count = engine
        .run(
            Op::Count,
            &Request::new("Note", ctx.clone()).where_(json!({ "text": { "eq": "slow-hook" } })),
        )
        .await
        .unwrap();
    assert_eq!(count, json!(1), "committed");
    // the hook goes on and finishes
    let wait = std::time::Instant::now();
    while hooked.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            wait.elapsed() < Duration::from_secs(30),
            "the hook finished"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    for (stop, task) in [(stop_wf, wf_task), (stop_fn, fn_task)] {
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the worker stopped")
            .unwrap();
    }
}
