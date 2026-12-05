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
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};
use temporalize::temporal::{register, ClientError, CountWorkflow, ModelProxy, TemporalizeClient};
use temporalize::{ActivityConfig, ErrorType, Failure, Op, Options, Origin, Request, Temporalize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AddNotes {
    queue: String,
    context: Value,
    texts: Vec<String>,
}

/// An app workflow: the caller's context, carried in the workflow input,
/// rides every activity it schedules.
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
        let notes = ModelProxy::new("Note", input.context).on_queue(input.queue);
        for text in input.texts {
            notes.create(ctx, json!({ "text": text })).await?;
        }
        Ok(notes.run(ctx, Op::Count, notes.request()).await?)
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
        .apply(&db)
        .await
        .unwrap();
    let registry = Arc::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .registry()
            .unwrap(),
    );
    let prefix = format!("tz-{}", unique());
    let origins: Arc<std::sync::Mutex<Vec<Origin>>> = Default::default();
    let log = origins.clone();
    let engine = Arc::new(Temporalize::new(
        registry,
        ormize::adapter::sea_orm::pool(db),
        Options::default()
            .queue_prefix(prefix.clone())
            // parton's hook: sees where each call came from, refuses a
            // context it does not trust
            .validate(move |v| {
                log.lock().unwrap().push(v.origin.clone());
                async move {
                    if v.request.context.get("forged").is_some() {
                        return Err(Failure::caller(ErrorType::Forbidden, "untrusted context"));
                    }
                    Ok(v.request)
                }
            }),
    ));
    let queue = engine.queue_map().queue_for("Note").unwrap().to_string();

    let url = temporalio_client::Url::from_str(&format!("http://{address}")).unwrap();
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .unwrap();
    let client = Client::new(connection, ClientOptions::new(namespace).build()).unwrap();

    // the worker is !Send: a blocking thread drives it
    let runtime = Arc::new(Runtime::from_current_tokio(Default::default()).unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::runtime::Handle::current();
    let worker_client = client.clone();
    let worker_engine = engine.clone();
    let worker_queue = queue.clone();
    let worker = tokio::task::spawn_blocking(move || {
        handle.block_on(async move {
            let mut opts = WorkerOptions::new(worker_queue.as_str()).build();
            register(&mut opts, worker_engine, &worker_queue, false).unwrap();
            opts.register_workflow::<AddNotesWorkflow>().unwrap();
            let w = Worker::new(&runtime, worker_client, opts).unwrap();
            w.run_until(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        })
    });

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

    // an app workflow passes the caller's context to its activities
    let add = |context: Value, id: String| {
        let client = client.clone();
        let queue = queue.clone();
        async move {
            let handle = client
                .start_workflow(
                    AddNotesWorkflow::run,
                    AddNotes {
                        queue: queue.clone(),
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
    let count = add(ctx.clone(), wf_id.clone()).await.unwrap();
    assert_eq!(count, json!(3));
    {
        let seen = origins.lock().unwrap();
        let from_app: Vec<&Origin> = seen
            .iter()
            .filter(|o| o.workflow_id.as_deref() == Some(wf_id.as_str()))
            .collect();
        assert_eq!(from_app.len(), 3, "{seen:?}");
        assert!(from_app
            .iter()
            .all(|o| o.workflow_type.as_deref() == Some("addNotesWorkflow")
                && o.queue.as_deref() == Some(queue.as_str())));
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

    // the hook refuses an untrusted context, and the workflow fails with it
    let refused = add(json!({"forged": true}), format!("{prefix}-forged"))
        .await
        .unwrap_err();
    assert!(
        format!("{refused:?}").contains("TemporalizeForbidden"),
        "{refused:?}"
    );

    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(30), worker)
        .await
        .expect("the worker stopped")
        .unwrap();
}
