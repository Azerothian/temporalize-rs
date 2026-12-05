use std::sync::Arc;

use ormize::definition::ExposedMethod;
use ormize::permission::{Permission, RoleBased, RoleBasedOptions};
use ormize::{describe, Models};
use sea_orm::{ConnectOptions, Database, DatabaseConnection};
use serde_json::{json, Value};
use temporalize::{ErrorType, Op, Options, Request, SortEntry, Temporalize};

mod task {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "tasks")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub name: String,
        pub done: bool,
        pub owner_id: Option<i32>,
        pub secret: Option<String>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

fn models() -> Models {
    Models::new().model(
        describe::<task::Entity>("Task")
            .class_method(
                "mutations",
                "shout",
                ExposedMethod::default(),
                |call| async move {
                    let s = call.args.get("text").and_then(Value::as_str).unwrap_or("");
                    Ok(json!(s.to_uppercase()))
                },
            )
            .instance_method("label", ExposedMethod::default(), |call| async move {
                let row = call.row.unwrap_or_default();
                Ok(json!(format!(
                    "{}:{}",
                    row["name"].as_str().unwrap_or(""),
                    row["secret"].as_str().unwrap_or("-")
                )))
            })
            .transform("finish", ExposedMethod::default(), |_call| {
                Ok(json!({ "done": true }))
            }),
    )
}

async fn db() -> DatabaseConnection {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(task::Entity)
        .apply(&db)
        .await
        .unwrap();
    db
}

/// `member` users see and write only their own tasks and never `secret`;
/// `admin` sees everything.
fn permission_for(ctx: &Value) -> Option<Arc<dyn Permission>> {
    let rules = json!({
        "member": {
            "field": { "Task": { "secret": "deny" } },
            "scope": { "Task": { "read": { "own": "ownerId" }, "write": { "own": "ownerId" } } }
        },
        "admin": {},
        "nobody": { "model": "deny" }
    });
    let role = ctx.get("role").and_then(Value::as_str).unwrap_or("member");
    Some(Arc::new(RoleBased::new(
        role,
        &rules,
        RoleBasedOptions {
            default_deny: false,
            ..Default::default()
        },
    )))
}

async fn engine(options: Options) -> Temporalize {
    let registry = Arc::new(models().registry().unwrap());
    let pool = ormize::adapter::sea_orm::pool(db().await);
    Temporalize::new(registry, pool, options.queue_prefix("app"))
}

fn admin() -> Value {
    json!({ "role": "admin", "user": { "id": 1 } })
}

fn member(id: i64) -> Value {
    json!({ "role": "member", "user": { "id": id } })
}

async fn seed(t: &Temporalize) {
    for (name, owner, secret) in [("a", 7, "s1"), ("b", 7, "s2"), ("c", 8, "s3")] {
        t.run(
            Op::Create,
            &Request::new("Task", admin())
                .input(json!({ "name": name, "done": false, "ownerId": owner, "secret": secret })),
        )
        .await
        .unwrap();
    }
}

fn kind(r: Result<Value, temporalize::Failure>) -> Option<ErrorType> {
    r.expect_err("expected a failure").kind
}

#[tokio::test]
async fn queues_are_per_model() {
    let t = engine(Options::default()).await;
    assert_eq!(t.queue_map().queue_for("Task"), Some("app.sqlite.Task"));
    let renamed = engine(Options::default().queue("Task", "legacy")).await;
    assert_eq!(renamed.queue_map().by_queue["legacy"], ["Task"]);
}

#[tokio::test]
async fn reads_write_and_count() {
    let t = engine(Options::default()).await;
    seed(&t).await;
    let all = t
        .run(
            Op::FindAll,
            &Request::new("task", admin())
                .order_by(vec![SortEntry::Directed("name".into(), "DESC".into())])
                .limit(2),
        )
        .await
        .unwrap();
    assert_eq!(all["total"], json!(3));
    let names: Vec<&str> = all["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["c", "b"]);

    let one = t
        .run(
            Op::FindOne,
            &Request::new("Task", admin()).where_(json!({"name": {"eq": "b"}})),
        )
        .await
        .unwrap();
    assert_eq!(one["name"], "b");
    let by_pk = t
        .run(
            Op::FindByPk,
            &Request::new("Task", admin()).id(one["id"].clone()),
        )
        .await
        .unwrap();
    assert_eq!(by_pk["name"], "b");
    let count = t
        .run(
            Op::Count,
            &Request::new("Task", admin()).where_(json!({"ownerId": {"eq": 7}})),
        )
        .await
        .unwrap();
    assert_eq!(count, json!(2));

    let updated = t
        .run(
            Op::Update,
            &Request::new("Task", admin())
                .where_(json!({"name": {"eq": "a"}}))
                .input(json!({"done": true})),
        )
        .await
        .unwrap();
    assert_eq!(updated[0]["done"], json!(true));
    let gone = t
        .run(
            Op::Destroy,
            &Request::new("Task", admin()).where_(json!({"name": {"eq": "c"}})),
        )
        .await
        .unwrap();
    assert_eq!(gone.as_array().unwrap().len(), 1);
    let left = t
        .run(Op::Count, &Request::new("Task", admin()))
        .await
        .unwrap();
    assert_eq!(left, json!(2));
}

#[tokio::test]
async fn the_context_is_required() {
    let t = engine(Options::default()).await;
    let no_ctx = Request::new("Task", Value::Null);
    assert_eq!(
        kind(t.run(Op::FindAll, &no_ctx).await),
        Some(ErrorType::ContextMissing)
    );
    let txn = Request::new("Task", json!({"transaction": 1}));
    assert_eq!(
        kind(t.run(Op::FindAll, &txn).await),
        Some(ErrorType::Validation)
    );
}

#[tokio::test]
async fn unknown_and_denied_models_look_the_same() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    let unknown = t.run(Op::FindAll, &Request::new("Nope", admin())).await;
    assert_eq!(kind(unknown), Some(ErrorType::UnknownModel));
    let denied = t
        .run(
            Op::FindAll,
            &Request::new("Task", json!({"role": "nobody"})),
        )
        .await;
    assert_eq!(kind(denied), Some(ErrorType::UnknownModel));
    // a worker refuses a model its queue does not host
    let elsewhere = t
        .run_on(
            "app.sqlite.Other",
            Op::FindAll,
            &Request::new("Task", admin()),
        )
        .await;
    assert_eq!(kind(elsewhere), Some(ErrorType::UnknownModel));
    assert!(t
        .run_on(
            "app.sqlite.Task",
            Op::FindAll,
            &Request::new("Task", admin())
        )
        .await
        .is_ok());
}

#[tokio::test]
async fn filters_and_orders_cannot_reach_hidden_fields() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    let by_secret = Request::new("Task", member(7)).where_(json!({"secret": {"eq": "s1"}}));
    assert_eq!(
        kind(t.run(Op::Count, &by_secret).await),
        Some(ErrorType::Forbidden)
    );
    let nested = Request::new("Task", member(7))
        .where_(json!({"or": [{"name": {"eq": "a"}}, {"secret": {"like": "s%"}}]}));
    assert_eq!(
        kind(t.run(Op::Count, &nested).await),
        Some(ErrorType::Forbidden)
    );
    let col = Request::new("Task", member(7)).where_(json!({"name": {"col": "secret"}}));
    assert_eq!(
        kind(t.run(Op::Count, &col).await),
        Some(ErrorType::Forbidden)
    );
    let quantifier = Request::new("Task", member(7)).where_(json!({"name": {"some": {}}}));
    assert_eq!(
        kind(t.run(Op::Count, &quantifier).await),
        Some(ErrorType::Forbidden)
    );
    let regex = Request::new("Task", member(7)).where_(json!({"name": {"regexp": "^a"}}));
    assert_eq!(
        kind(t.run(Op::Count, &regex).await),
        Some(ErrorType::Forbidden)
    );
    let order = Request::new("Task", member(7)).order_by(vec![SortEntry::Field("secret".into())]);
    assert_eq!(
        kind(t.run(Op::FindAll, &order).await),
        Some(ErrorType::Forbidden)
    );
    let bad_page = Request::new("Task", member(7)).limit(0);
    assert_eq!(
        kind(t.run(Op::FindAll, &bad_page).await),
        Some(ErrorType::Validation)
    );
}

#[tokio::test]
async fn scopes_and_projection_apply() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    let mine = t
        .run(Op::FindAll, &Request::new("Task", member(7)))
        .await
        .unwrap();
    assert_eq!(mine["total"], json!(2));
    for row in mine["rows"].as_array().unwrap() {
        assert!(row.get("secret").is_none(), "{row}");
    }
    // a create is stamped with the caller; a hidden field can't be written
    let created = t
        .run(
            Op::Create,
            &Request::new("Task", member(9)).input(json!({"name": "z", "done": false})),
        )
        .await
        .unwrap();
    assert_eq!(created[0]["ownerId"], json!(9));
    let secret =
        Request::new("Task", member(9)).input(json!({"name": "y", "done": false, "secret": "x"}));
    assert_eq!(
        kind(t.run(Op::Create, &secret).await),
        Some(ErrorType::Forbidden)
    );
    // an update outside the caller's rows matches nothing
    let theirs = t
        .run(
            Op::Update,
            &Request::new("Task", member(9))
                .where_(json!({"name": {"eq": "a"}}))
                .input(json!({"done": true})),
        )
        .await
        .unwrap();
    assert_eq!(theirs, json!([]));
}

#[tokio::test]
async fn bulk_writes_need_a_filter_or_all() {
    let t = engine(Options::default()).await;
    seed(&t).await;
    let bulk = Request::new("Task", admin()).input(json!({"done": true}));
    assert_eq!(
        kind(t.run(Op::Update, &bulk).await),
        Some(ErrorType::UnscopedMutation)
    );
    assert_eq!(
        kind(t.run(Op::Destroy, &bulk).await),
        Some(ErrorType::UnscopedMutation)
    );
    let rows = t.run(Op::Update, &bulk.clone().all()).await.unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn read_only_refuses_writes() {
    let t = engine(Options::default().read_only(true)).await;
    let create = Request::new("Task", admin()).input(json!({"name": "x", "done": false}));
    assert_eq!(
        kind(t.run(Op::Create, &create).await),
        Some(ErrorType::Forbidden)
    );
    assert!(t
        .run(Op::Count, &Request::new("Task", admin()))
        .await
        .is_ok());
}

#[tokio::test]
async fn methods_and_transforms() {
    let t = engine(Options::default()).await;
    seed(&t).await;
    let shout = t
        .run(
            Op::ClassMethod,
            &Request::new("Task", admin()).method("shout", Some(json!({"text": "hi"}))),
        )
        .await
        .unwrap();
    assert_eq!(shout, json!("HI"));
    let a = t
        .run(
            Op::FindOne,
            &Request::new("Task", admin()).where_(json!({"name": {"eq": "a"}})),
        )
        .await
        .unwrap();
    let label = t
        .run(
            Op::InstanceMethod,
            &Request::new("Task", admin())
                .id(a["id"].clone())
                .method("label", None),
        )
        .await
        .unwrap();
    assert_eq!(label, json!("a:s1"));
    let finished = t
        .run(
            Op::InstanceMethod,
            &Request::new("Task", admin())
                .id(a["id"].clone())
                .method("finish", None),
        )
        .await
        .unwrap();
    assert_eq!(finished["done"], json!(true));
    let missing = Request::new("Task", admin())
        .id(json!(999))
        .method("label", None);
    assert_eq!(
        kind(t.run(Op::InstanceMethod, &missing).await),
        Some(ErrorType::NotFound)
    );
    let nope = Request::new("Task", admin()).method("nope", None);
    assert_eq!(
        kind(t.run(Op::ClassMethod, &nope).await),
        Some(ErrorType::UnknownMethod)
    );
}

#[tokio::test]
async fn hooks_can_rewrite_or_refuse_a_request() {
    use std::sync::Mutex;
    use temporalize::{Failure, Origin};

    let seen: Arc<Mutex<Vec<(Op, Origin)>>> = Default::default();
    let log = seen.clone();
    let options = Options::default()
        .resolve_permission(permission_for)
        // a caller names itself with a token; the hook swaps it for the
        // context the token stands for, and refuses anything else
        .validate(move |v| {
            log.lock().unwrap().push((v.op, v.origin.clone()));
            async move {
                let mut req = v.request;
                match req.context.get("token").and_then(Value::as_str) {
                    Some("ann") => {
                        req.context = member(7);
                        Ok(req)
                    }
                    Some("root") => {
                        req.context = admin();
                        Ok(req)
                    }
                    _ => Err(Failure::caller(ErrorType::Forbidden, "bad token")),
                }
            }
        });
    let t = engine(options).await;
    seed_with(&t, json!({"token": "root"})).await;

    // the hook supplied the real context: ann sees her own two tasks
    let mine = t
        .run(Op::Count, &Request::new("Task", json!({"token": "ann"})))
        .await
        .unwrap();
    assert_eq!(mine, json!(2));
    // a claimed role in the payload is not trusted
    let forged = Request::new("Task", json!({"role": "admin", "user": {"id": 7}}));
    assert_eq!(
        kind(t.run(Op::Count, &forged).await),
        Some(ErrorType::Forbidden)
    );
    // the hook runs before the context check, so it can supply one
    let none = Request::new("Task", Value::Null);
    assert_eq!(
        kind(t.run(Op::Count, &none).await),
        Some(ErrorType::Forbidden)
    );
    // a worker's queue check runs after the hook
    let elsewhere = t
        .run_on(
            "app.sqlite.Other",
            Op::Count,
            &Request::new("Task", json!({"token": "ann"})),
        )
        .await;
    assert_eq!(kind(elsewhere), Some(ErrorType::UnknownModel));
    let origins = seen.lock().unwrap();
    assert_eq!(
        origins.last().unwrap().1.queue.as_deref(),
        Some("app.sqlite.Other")
    );
    assert!(origins[0].1.queue.is_none());
}

async fn seed_with(t: &Temporalize, ctx: Value) {
    for (name, owner) in [("a", 7), ("b", 7), ("c", 8)] {
        t.run(
            Op::Create,
            &Request::new("Task", ctx.clone())
                .input(json!({ "name": name, "done": false, "ownerId": owner })),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_whole_mutation_runs_directly_even_when_a_plugin_claims_the_model() {
    use ormize::plugin::{MutationCall, MutationPlugin};
    use ormize::write::MutationArgs;

    /// Claims every model; must never be called by temporalize, the executor.
    struct Claim;
    impl MutationPlugin for Claim {
        fn claims(&self, _: &str) -> bool {
            true
        }
        fn mutate(
            &self,
            _: MutationCall,
        ) -> ormize::adapter::BoxFut<'static, Result<Vec<ormize::read::Row>, ormize::OrmError>>
        {
            Box::pin(async { Err(ormize::OrmError::msg("handed off again")) })
        }
    }
    let mut registry = models().registry().unwrap();
    registry.plugins.mutation = Some(Arc::new(Claim));
    let t = Temporalize::new(
        Arc::new(registry),
        ormize::adapter::sea_orm::pool(db().await),
        Options::default().resolve_permission(permission_for),
    );
    let req = Request {
        mutation: Some(MutationArgs {
            create: vec![json!({"name": "m", "done": false})],
            ..Default::default()
        }),
        ..Request::new("Task", member(5))
    };
    let rows = t.run(Op::Mutate, &req).await.unwrap();
    assert_eq!(rows[0]["ownerId"], json!(5), "scoped as the caller: {rows}");
    // each entry is guarded like its operation: a hidden field is refused
    let hidden = Request {
        mutation: Some(MutationArgs {
            create: vec![json!({"name": "n", "done": false, "secret": "x"})],
            ..Default::default()
        }),
        ..Request::new("Task", member(5))
    };
    assert_eq!(
        kind(t.run(Op::Mutate, &hidden).await),
        Some(ErrorType::Forbidden)
    );
    // an empty bulk update needs `all`
    let bulk = Request {
        mutation: Some(MutationArgs {
            update: vec![json!({"where": {}, "input": {"done": true}})],
            ..Default::default()
        }),
        ..Request::new("Task", member(5))
    };
    assert_eq!(
        kind(t.run(Op::Mutate, &bulk).await),
        Some(ErrorType::UnscopedMutation)
    );
}

#[tokio::test]
async fn a_csv_upload_runs_directly_and_each_row_is_guarded() {
    use ormize::csv::{CsvOperation, RowArgs};
    use temporalize::CsvUpload;

    let t = engine(Options::default().resolve_permission(permission_for)).await;
    let rows = |text: &[(&str, Value)]| {
        text.iter()
            .enumerate()
            .map(|(i, (name, extra))| {
                let mut input = json!({"name": name, "done": false});
                if let Value::Object(e) = extra {
                    input.as_object_mut().unwrap().extend(e.clone());
                }
                (
                    i + 1,
                    RowArgs {
                        input: Some(input),
                        where_: None,
                    },
                )
            })
            .collect::<Vec<_>>()
    };
    let req = |rows| Request {
        csv: Some(CsvUpload {
            op: CsvOperation::Create,
            rows,
        }),
        ..Request::new("Task", member(4))
    };
    let out = t
        .run(Op::Csv, &req(rows(&[("a", json!({})), ("b", json!({}))])))
        .await
        .unwrap();
    assert_eq!(out.as_array().unwrap().len(), 2);
    assert_eq!(out[0]["ownerId"], json!(4), "scoped as the caller: {out}");
    // a hidden column in any row refuses the upload
    let hidden = req(rows(&[("c", json!({})), ("d", json!({"secret": "x"}))]));
    assert_eq!(
        kind(t.run(Op::Csv, &hidden).await),
        Some(ErrorType::Forbidden)
    );
    let count = t
        .run(Op::Count, &Request::new("Task", admin()))
        .await
        .unwrap();
    assert_eq!(count, json!(2), "nothing of the refused upload was written");
}
