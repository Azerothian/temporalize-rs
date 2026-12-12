use std::sync::Arc;

use ormize::adapter::Stmt;
use ormize::definition::{ExposedMethod, MethodArg, MethodType};
use ormize::entity::ModelBuilder;
use ormize::model::Event;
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
        #[sea_orm(has_many)]
        pub notes: HasMany<super::note::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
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
        pub task_id: Option<i32>,
        #[sea_orm(belongs_to, from = "task_id", to = "id", on_delete = "SetNull")]
        pub task: HasOne<super::task::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// `Note`'s hooks: the `before` query hook hides `hidden` notes (it sees
/// only the caller's `where`), the `after` output hook drops `drop` notes
/// and upper-cases the rest.
fn note_hooks(m: ModelBuilder<note::Entity>) -> ModelBuilder<note::Entity> {
    m.before(|h| match h.event {
        Event::Query => {
            if !h.context.is_object() {
                return Err(ormize::OrmError::msg("the hook sees the caller's context"));
            }
            let mut v = h.value;
            let hide = json!({ "text": { "ne": "hidden" } });
            v["where"] = match v["where"].take() {
                Value::Null => hide,
                w => json!({ "and": [w, hide] }),
            };
            Ok(v)
        }
        _ => Ok(h.value),
    })
    .after(|h| match h.event {
        Event::Output if h.value["text"] == "drop" => Ok(Value::Null),
        Event::Output => {
            let mut v = h.value;
            v["text"] = json!(v["text"].as_str().unwrap_or("").to_uppercase());
            Ok(v)
        }
        _ => Ok(h.value),
    })
}

fn models() -> Models {
    Models::new()
        .model(note_hooks(
            describe::<note::Entity>("Note").writable("taskId"),
        ))
        .model(task_model())
}

fn rename_decl() -> ExposedMethod {
    let mut decl = ExposedMethod::default();
    decl.args.insert(
        "to".into(),
        MethodArg {
            type_: MethodType::gql("String!"),
            description: None,
        },
    );
    decl
}

fn task_model() -> ModelBuilder<task::Entity> {
    describe::<task::Entity>("Task")
        .has_many("notes", task::Relation::Note)
        .class_method(
            "mutations",
            "ghost",
            ExposedMethod::default(),
            |call| async move {
                // a write through the method's connection, then a failure:
                // the call's transaction must take the write back
                call.conn
                    .execute(Stmt::new(
                        "INSERT INTO tasks (name, done) VALUES ('ghost', false)",
                        vec![],
                    ))
                    .await?;
                Err(ormize::OrmError::msg("boom"))
            },
        )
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
        })
        .transform("rename", rename_decl(), |call| {
            Ok(json!({ "name": call.args["to"] }))
        })
}

async fn db() -> DatabaseConnection {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let db = Database::connect(opts).await.unwrap();
    db.get_schema_builder()
        .register(task::Entity)
        .register(note::Entity)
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
        "nobody": { "model": "deny" },
        "noFinish": { "mutationInstanceMethods": { "Task": { "finish": "deny" } } },
        "noCsv": { "mutationCsv": { "Task": "deny" } },
        "noMutations": { "mutation": { "Task": "deny" } },
        "noNotes": { "relationship": { "Task": { "notes": "deny" } } }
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
    let req =
        |rows| Request::new("Task", member(4)).csv(CsvUpload::new(CsvOperation::Create, rows));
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

fn mutation(m: Value) -> ormize::write::MutationArgs {
    let req: Request = serde_json::from_value(json!({
        "model": "Task", "context": {}, "mutation": m
    }))
    .expect("a mutation on the wire, absent lists empty");
    req.mutation.unwrap()
}

fn mutate(ctx: Value, m: Value) -> Request {
    Request::new("Task", ctx).mutation(mutation(m))
}

#[tokio::test]
async fn mutate_entries_pass_their_single_op_guards() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    let refused = |m: Value| mutate(member(7), m);
    // restore and select entries need a filter, as update / delete do
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(json!({"restore": [{}]}))).await),
        Some(ErrorType::UnscopedMutation)
    );
    assert_eq!(
        kind(
            t.run(
                Op::Mutate,
                &refused(json!({"select": [{"where": {}, "input": {}}]}))
            )
            .await
        ),
        Some(ErrorType::UnscopedMutation)
    );
    // a select entry takes relationship verbs only
    let scalar = json!({"select": [{"where": {"name": {"eq": "a"}}, "input": {"done": true}}]});
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(scalar)).await),
        Some(ErrorType::Forbidden)
    );
    // an update entry's limit is checked
    let limit =
        json!({"update": [{"where": {"name": {"eq": "a"}}, "input": {"done": true}, "limit": 0}]});
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(limit)).await),
        Some(ErrorType::Validation)
    );
    // a delete entry's filter is checked against the field gates
    assert_eq!(
        kind(
            t.run(
                Op::Mutate,
                &refused(json!({"delete": [{"secret": {"eq": "s1"}}]}))
            )
            .await
        ),
        Some(ErrorType::Forbidden)
    );
    // `apply` goes through the transform gate, the method lookup and the
    // declared args
    let finish = json!({"update": [{"where": {"name": {"eq": "a"}}, "input": {}}], "apply": {"finish": true}});
    assert_eq!(
        kind(
            t.run(
                Op::Mutate,
                &mutate(
                    json!({"role": "noFinish", "user": {"id": 7}}),
                    finish.clone()
                )
            )
            .await
        ),
        Some(ErrorType::Forbidden)
    );
    let unknown = json!({"update": [{"where": {"name": {"eq": "a"}}, "input": {}}], "apply": {"label": true}});
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(unknown)).await),
        Some(ErrorType::UnknownMethod)
    );
    let bad_args = json!({"update": [{"where": {"name": {"eq": "a"}}, "input": {}}], "apply": {"rename": {"to": 5}}});
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(bad_args)).await),
        Some(ErrorType::Validation)
    );
    let rows = t.run(Op::Mutate, &refused(finish)).await.unwrap();
    assert_eq!(rows[0]["done"], json!(true), "{rows}");
    // an empty mutation passes the umbrella gate, then is refused
    assert_eq!(
        kind(
            t.run(
                Op::Mutate,
                &mutate(json!({"role": "noMutations", "user": {"id": 7}}), json!({}))
            )
            .await
        ),
        Some(ErrorType::Forbidden)
    );
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(json!({}))).await),
        Some(ErrorType::Validation)
    );
    // `all` covers one entry: per entry, or the request's for a single entry
    let two = json!({"update": [{"where": {}, "input": {"done": true}}], "delete": [{"name": {"eq": "b"}}]});
    assert_eq!(
        kind(t.run(Op::Mutate, &refused(two).all()).await),
        Some(ErrorType::Validation),
        "the request's all never reaches several entries"
    );
    let per_entry = json!({"update": [{"where": {}, "input": {"done": true}, "all": true}], "delete": [{"name": {"eq": "b"}}]});
    let rows = t.run(Op::Mutate, &refused(per_entry)).await.unwrap();
    assert_eq!(
        rows.as_array().unwrap().len(),
        3,
        "a, b updated; b deleted: {rows}"
    );
    let left = t
        .run(Op::Count, &Request::new("Task", member(7)))
        .await
        .unwrap();
    assert_eq!(left, json!(1), "the update stayed in the caller's scope");
    let single = refused(json!({"update": [{"where": {}, "input": {"done": false}}]})).all();
    let rows = t.run(Op::Mutate, &single).await.unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_failed_write_leaves_nothing_behind() {
    let t = engine(Options::default()).await;
    seed(&t).await;
    // the second entry fails in the writer (a nested note without its
    // required text): the first entry is rolled back with it
    let m = json!({
        "create": [{"name": "kept?", "done": false}],
        "update": [{"where": {"name": {"eq": "a"}}, "input": {"notes": {"create": {"text": null}}}}]
    });
    let out = t.run(Op::Mutate, &mutate(admin(), m)).await;
    assert!(out.is_err(), "{out:?}");
    let count = t
        .run(Op::Count, &Request::new("Task", admin()))
        .await
        .unwrap();
    assert_eq!(count, json!(3), "the create was taken back");
}

#[tokio::test]
async fn select_runs_relationship_verbs_on_the_matched_rows() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    for text in ["n1", "n2"] {
        t.run(
            Op::Create,
            &Request::new("Note", admin()).input(json!({ "text": text })),
        )
        .await
        .unwrap();
    }
    let a = t
        .run(
            Op::FindOne,
            &Request::new("Task", admin()).where_(json!({"name": {"eq": "a"}})),
        )
        .await
        .unwrap();
    let select = |ctx: Value| {
        Request::new("Task", ctx)
            .where_(json!({"name": {"eq": "a"}}))
            .input(json!({"notes": {"add": {"text": {"eq": "n1"}}}}))
    };
    let rows = t.run(Op::Select, &select(admin())).await.unwrap();
    assert_eq!(rows[0]["name"], "a");
    let linked = t
        .run(
            Op::Count,
            &Request::new("Note", admin()).where_(json!({"taskId": {"eq": a["id"]}})),
        )
        .await
        .unwrap();
    assert_eq!(linked, json!(1));
    // gated and scoped as an update
    let scalar = Request::new("Task", admin())
        .where_(json!({"name": {"eq": "a"}}))
        .input(json!({"done": true}));
    assert_eq!(
        kind(t.run(Op::Select, &scalar).await),
        Some(ErrorType::Forbidden)
    );
    assert_eq!(
        kind(
            t.run(
                Op::Select,
                &select(json!({"role": "noNotes", "user": {"id": 1}}))
            )
            .await
        ),
        Some(ErrorType::Forbidden)
    );
    let unscoped = Request::new("Task", admin()).input(json!({}));
    assert_eq!(
        kind(t.run(Op::Select, &unscoped).await),
        Some(ErrorType::UnscopedMutation)
    );
    // outside the caller's scope: nothing matched, nothing linked
    let theirs = t.run(Op::Select, &select(member(8))).await.unwrap();
    assert_eq!(theirs, json!([]));
}

#[tokio::test]
async fn read_hooks_see_the_callers_half_and_shape_rows() {
    let t = engine(Options::default()).await;
    for text in ["one", "hidden", "drop"] {
        t.run(
            Op::Create,
            &Request::new("Note", admin()).input(json!({ "text": text })),
        )
        .await
        .unwrap();
    }
    let all = t
        .run(Op::FindAll, &Request::new("Note", admin()))
        .await
        .unwrap();
    // `before` hid `hidden` (from the total too); `after` dropped `drop`
    // from the rows and upper-cased the rest
    assert_eq!(all["total"], json!(2), "{all}");
    assert_eq!(
        all["rows"],
        json!([{"id": 1, "text": "ONE", "taskId": null}])
    );
    // the hook's filter is merged with the caller's
    let filtered = t
        .run(
            Op::Count,
            &Request::new("Note", admin()).where_(json!({"text": {"eq": "hidden"}})),
        )
        .await
        .unwrap();
    assert_eq!(filtered, json!(0));
}

#[tokio::test]
async fn transform_params_are_checked_against_their_args() {
    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    let a = t
        .run(
            Op::FindOne,
            &Request::new("Task", admin()).where_(json!({"name": {"eq": "a"}})),
        )
        .await
        .unwrap();
    let call = |method: &str, args: Option<Value>| {
        Request::new("Task", admin())
            .id(a["id"].clone())
            .method(method, args)
    };
    assert_eq!(
        kind(
            t.run(Op::InstanceMethod, &call("rename", Some(json!({"to": 5}))))
                .await
        ),
        Some(ErrorType::Validation)
    );
    assert_eq!(
        kind(t.run(Op::InstanceMethod, &call("rename", None)).await),
        Some(ErrorType::Validation),
        "a required arg"
    );
    assert_eq!(
        kind(
            t.run(Op::InstanceMethod, &call("finish", Some(json!({"x": 1}))))
                .await
        ),
        Some(ErrorType::Validation),
        "takes no arguments"
    );
    let renamed = t
        .run(
            Op::InstanceMethod,
            &call("rename", Some(json!({"to": "zz"}))),
        )
        .await
        .unwrap();
    assert_eq!(renamed["name"], "zz");
    // the transform gate
    let denied = Request::new("Task", json!({"role": "noFinish", "user": {"id": 7}}))
        .id(a["id"].clone())
        .method("finish", None);
    assert_eq!(
        kind(t.run(Op::InstanceMethod, &denied).await),
        Some(ErrorType::Forbidden)
    );
}

#[tokio::test]
async fn methods_run_in_the_calls_transaction() {
    let t = engine(Options::default()).await;
    let ghost = Request::new("Task", admin()).method("ghost", None);
    let out = t.run(Op::ClassMethod, &ghost).await;
    assert_eq!(out.unwrap_err().message, "boom");
    let count = t
        .run(Op::Count, &Request::new("Task", admin()))
        .await
        .unwrap();
    assert_eq!(count, json!(0), "the method's write was rolled back");
}

/// Behind a pooler in transaction mode (ormize's `transaction_pooling`
/// wrapper): reads and writes run, a write and its commit fence share the
/// call's one transaction (a fence's own write commits or rolls back with
/// the call), and a failed method or mutation still leaves nothing behind.
#[tokio::test]
async fn calls_run_through_a_transaction_pooling_pool() {
    let options = Options::default()
        .resolve_permission(permission_for)
        .commit_fence(|c| {
            Box::pin(async move {
                assert!(c.connection.in_transaction(), "the call's transaction");
                // the host's record of the call, in the call's transaction
                c.connection
                    .execute(Stmt::new(
                        "INSERT INTO notes (text) VALUES ('fence')",
                        vec![],
                    ))
                    .await
                    .map_err(|e| {
                        temporalize::Failure::caller(ErrorType::Validation, e.to_string())
                    })?;
                if c.request.input.as_ref().map(|i| &i["name"]) == Some(&json!("refused")) {
                    return Err(temporalize::Failure::out_of_time());
                }
                Ok(())
            })
        });
    let registry = Arc::new(models().registry().unwrap());
    let pool = ormize::adapter::transaction_pooling(ormize::adapter::sea_orm::pool(db().await));
    assert!(!pool.in_transaction());
    let t = Temporalize::new(registry, pool, options.queue_prefix("app"));
    seed(&t).await;
    assert_eq!(count_all(&t).await, json!(3));
    let refused = t
        .run(
            Op::Create,
            &Request::new("Task", admin()).input(json!({"name": "refused", "done": false})),
        )
        .await;
    assert_eq!(kind(refused), Some(ErrorType::Unavailable));
    assert_eq!(
        count_all(&t).await,
        json!(3),
        "the refused call rolled back"
    );
    let notes = t
        .run(Op::Count, &Request::new("Note", admin()))
        .await
        .unwrap();
    assert_eq!(
        notes,
        json!(3),
        "the fence wrote with each committed call, and not with the refused one"
    );
    let ghost = Request::new("Task", admin()).method("ghost", None);
    assert_eq!(
        t.run(Op::ClassMethod, &ghost).await.unwrap_err().message,
        "boom"
    );
    let m = json!({
        "create": [{"name": "kept?", "done": false}],
        "update": [{"where": {"name": {"eq": "a"}}, "input": {"notes": {"create": {"text": null}}}}]
    });
    assert!(t.run(Op::Mutate, &mutate(admin(), m)).await.is_err());
    assert_eq!(
        count_all(&t).await,
        json!(3),
        "the failed calls left nothing"
    );
    let rows = t
        .run(
            Op::FindAll,
            &Request::new("Task", member(7))
                .order_by(vec![SortEntry::Directed("name".into(), "ASC".into())]),
        )
        .await
        .unwrap();
    assert_eq!(rows["total"], json!(2), "the caller's scope applies");
    assert!(
        rows["rows"][0].get("secret").is_none(),
        "and its projection"
    );
}

#[tokio::test]
async fn csv_uploads_check_their_gate_keys_and_transforms() {
    use ormize::csv::{CsvOperation, RowArgs};
    use temporalize::CsvUpload;

    let t = engine(Options::default().resolve_permission(permission_for)).await;
    seed(&t).await;
    let row = |n: usize, name: &str| {
        (
            n,
            RowArgs {
                input: Some(json!({"name": format!("{name}!")})),
                where_: Some(json!({"name": {"eq": name}})),
            },
        )
    };
    let upload = CsvUpload::new(CsvOperation::Update, vec![row(1, "a"), row(2, "b")]).apply(Some(
        serde_json::from_value(json!({"finish": true})).unwrap(),
    ));
    // TS ormize's names on the wire
    assert_eq!(
        serde_json::to_value(&upload).unwrap(),
        json!({
            "op": "update",
            "rows": [
                {"row": 1, "input": {"name": "a!"}, "where": {"name": {"eq": "a"}}},
                {"row": 2, "input": {"name": "b!"}, "where": {"name": {"eq": "b"}}}
            ],
            "apply": {"finish": true}
        })
    );
    let back: CsvUpload = serde_json::from_value(serde_json::to_value(&upload).unwrap()).unwrap();
    assert_eq!(back, upload);

    let denied =
        Request::new("Task", json!({"role": "noCsv", "user": {"id": 7}})).csv(upload.clone());
    assert_eq!(
        kind(t.run(Op::Csv, &denied).await),
        Some(ErrorType::Forbidden)
    );
    // an update row with no key would match every row
    let keyless = CsvUpload::new(
        CsvOperation::Update,
        vec![(
            1,
            RowArgs {
                input: Some(json!({"done": true})),
                where_: None,
            },
        )],
    );
    assert_eq!(
        kind(
            t.run(Op::Csv, &Request::new("Task", member(7)).csv(keyless))
                .await
        ),
        Some(ErrorType::UnscopedMutation)
    );
    // the upload's transforms reach the writer
    let rows = t
        .run(
            Op::Csv,
            &Request::new("Task", member(7)).csv(upload.clone()),
        )
        .await
        .unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 2, "{rows}");
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .all(|r| r["done"] == json!(true)),
        "{rows}"
    );
    // and are gated like `apply`
    let no_finish =
        Request::new("Task", json!({"role": "noFinish", "user": {"id": 7}})).csv(upload);
    assert_eq!(
        kind(t.run(Op::Csv, &no_finish).await),
        Some(ErrorType::Forbidden)
    );
    // a row that matches nothing (here: outside the scope) fails the upload
    let theirs = CsvUpload::new(
        CsvOperation::Delete,
        vec![(
            1,
            RowArgs {
                input: None,
                where_: Some(json!({"name": {"eq": "c"}})),
            },
        )],
    );
    let err = t
        .run(Op::Csv, &Request::new("Task", member(7)).csv(theirs))
        .await
        .unwrap_err();
    assert_eq!(err.kind, Some(ErrorType::Validation));
    assert!(err.message.contains("CSV_ROW_NO_MATCH"), "{err}");
}

#[tokio::test]
async fn switches_expose_and_regex() {
    let off = engine(Options {
        expose_class_methods: false,
        expose_instance_methods: false,
        regex_operators: true,
        ..Default::default()
    })
    .await;
    seed(&off).await;
    let shout = Request::new("Task", admin()).method("shout", Some(json!({"text": "hi"})));
    assert_eq!(
        kind(off.run(Op::ClassMethod, &shout).await),
        Some(ErrorType::UnknownMethod)
    );
    let label = Request::new("Task", admin())
        .id(json!(1))
        .method("label", None);
    assert_eq!(
        kind(off.run(Op::InstanceMethod, &label).await),
        Some(ErrorType::UnknownMethod)
    );
    // regex operators pass the guard (SQLite has no REGEXP: the database
    // refuses it, retryably)
    let regex = Request::new("Task", admin()).where_(json!({"name": {"regexp": "^a"}}));
    let out = off.run(Op::Count, &regex).await;
    assert!(
        out.as_ref().map_or_else(|e| e.retryable(), |_| true),
        "{out:?}"
    );
}

#[cfg(feature = "temporal")]
#[test]
fn generic_workflows_take_activity_options() {
    use std::time::Duration;
    use temporalio_common::ActivityCloseTimeouts;
    use temporalize::temporal::activity_options;
    use temporalize::ActivityConfig;

    let default = activity_options(None).unwrap();
    assert!(matches!(
        default.close_timeouts,
        ActivityCloseTimeouts::StartToClose(d) if d == Duration::from_secs(60)
    ));
    let req: Request = serde_json::from_value(json!({
        "model": "Task", "context": {},
        "activityOptions": {"startToCloseTimeout": "5 minutes", "heartbeatTimeout": 1500,
                            "retry": {"maximumAttempts": 3}}
    }))
    .unwrap();
    let o = activity_options(req.activity_options.as_ref()).unwrap();
    assert!(matches!(
        o.close_timeouts,
        ActivityCloseTimeouts::StartToClose(d) if d == Duration::from_secs(300)
    ));
    assert_eq!(o.heartbeat_timeout, Some(Duration::from_millis(1500)));
    assert_eq!(o.retry_policy.unwrap().maximum_attempts(), 3);
    let bad: ActivityConfig =
        serde_json::from_value(json!({"scheduleToCloseTimeout": "soon"})).unwrap();
    assert_eq!(
        activity_options(Some(&bad)).unwrap_err().kind,
        Some(ErrorType::Validation)
    );
}

#[test]
fn per_model_activity_names_are_lowercase_kebab_case() {
    use temporalize::model_service_name;

    assert_eq!(model_service_name("Task"), "task");
    assert_eq!(model_service_name("Note"), "note");
    assert_eq!(model_service_name("OrderItem"), "order-item");
    assert_eq!(model_service_name("HTTPRequest"), "http-request");
    assert_eq!(model_service_name("user_profile"), "user-profile");
    assert_eq!(model_service_name("API2Client"), "api2-client");

    assert_eq!(Op::Create.activity("Task"), "task.create");
    assert_eq!(Op::FindAll.activity("OrderItem"), "order-item.findAll");
    assert_eq!(Op::FindByPk.activity("Note"), "note.findByPk");
    assert_eq!(Op::from_str_name("findAll"), Some(Op::FindAll));
    assert_eq!(Op::from_str_name("nope"), None);

    // Request defaults model and context when omitted on the wire.
    let req: Request = serde_json::from_value(json!({"input": {"name": "a"}})).unwrap();
    assert!(req.model.is_empty());
    assert!(req.context.is_null());
}

#[cfg(feature = "temporal")]
#[tokio::test]
async fn each_model_queue_registers_only_its_own_per_model_activities() {
    use temporalize::temporal::TemporalizeActivities;

    let t = Arc::new(engine(Options::default()).await);
    let task_queue = t.queue_map().queue_for("Task").unwrap().to_string();
    let note_queue = t.queue_map().queue_for("Note").unwrap().to_string();
    assert_ne!(task_queue, note_queue);
    assert_eq!(t.queue_map().models_on(&task_queue), ["Task"]);
    assert_eq!(t.queue_map().models_on(&note_queue), ["Note"]);

    let task_acts = TemporalizeActivities::new(t.clone(), &task_queue);
    let note_acts = TemporalizeActivities::new(t.clone(), &note_queue);

    let task_names = task_acts.activity_names();
    let note_names = note_acts.activity_names();
    assert_eq!(task_names.len(), Op::ALL.len());
    assert_eq!(note_names.len(), Op::ALL.len());
    assert!(task_names.iter().all(|n| n.starts_with("task.")));
    assert!(note_names.iter().all(|n| n.starts_with("note.")));
    assert!(task_names.contains(&"task.create".to_string()));
    assert!(task_names.contains(&"task.findAll".to_string()));
    assert!(note_names.contains(&"note.create".to_string()));
    assert!(!task_names.contains(&"note.create".to_string()));
    assert!(!note_names.contains(&"task.create".to_string()));
}

mod functions {
    use std::sync::Mutex;

    use super::count_all;
    use super::*;
    use temporalize::{handler, Completion, Failure, Function};

    /// `task.*` belongs to the model, so functions use services of their own.
    fn functions(t: Temporalize) -> Temporalize {
        t.function(Function::read(
            "board.count_mine",
            handler(|cx, _input| {
                Box::pin(async move {
                    // the caller's gates and scope apply inside a function
                    cx.run(Op::Count, Request::new("Task", Value::Null)).await
                })
            }),
        ))
        .unwrap()
        .function(Function::write(
            "board.add_two",
            handler(|cx, input| {
                Box::pin(async move {
                    for name in ["first", "second"] {
                        cx.run(
                            Op::Create,
                            Request::new("Task", Value::Null)
                                .input(json!({ "name": name, "done": false, "ownerId": 7 })),
                        )
                        .await?;
                        if input["fail"] == json!(name) {
                            return Err(Failure::caller(ErrorType::Validation, "stop"));
                        }
                    }
                    Ok(json!("ok"))
                })
            }),
        ))
        .unwrap()
        .function(Function::read(
            "board.sneaky",
            handler(|cx, _input| {
                Box::pin(async move {
                    cx.run(
                        Op::Create,
                        Request::new("Task", Value::Null)
                            .input(json!({"name": "x", "done": false})),
                    )
                    .await
                })
            }),
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn names_are_checked_and_queued() {
        let t = engine(Options::default()).await;
        let noop = || handler(|_cx, _input| Box::pin(async { Ok(Value::Null) }));
        for bad in ["nodot", "Board.x", "board.", "board.Do", "bo ard.x"] {
            let refused = engine(Options::default())
                .await
                .function(Function::read(bad, noop()))
                .err()
                .expect("refused");
            assert_eq!(refused.kind, Some(ErrorType::Validation), "{bad}");
        }
        // a model's service is the model's
        let clash = t
            .function(Function::read("task.archive", noop()))
            .err()
            .unwrap();
        assert!(clash.message.contains("model 'Task'"), "{}", clash.message);

        let t = functions(engine(Options::default()).await)
            .function(Function::read("report.daily", noop()).on_queue("reports"))
            .unwrap();
        assert!(t.function(Function::read("report.daily", noop())).is_err());
    }

    #[tokio::test]
    async fn the_queue_map_lists_functions() {
        let noop = || handler(|_cx, _input| Box::pin(async { Ok(Value::Null) }));
        let t = engine(Options::default())
            .await
            .function(Function::read("board.list", noop()))
            .unwrap()
            .function(Function::read("report.daily", noop()).on_queue("reports"))
            .unwrap();
        let map = t.queue_map();
        assert_eq!(map.queue_for_function("board.list"), Some("app.functions"));
        assert_eq!(map.functions_on("reports"), ["report.daily"]);
        assert!(map.queues().contains(&"app.functions".to_string()));
        assert!(map
            .activity_names_for_queue("reports")
            .contains(&"report.daily".to_string()));
        assert!(map.all_activity_names().contains(&"board.list".to_string()));
        // plain JSON both ways, and a map from before functions still reads
        let back: temporalize::QueueMap =
            serde_json::from_value(serde_json::to_value(map).unwrap()).unwrap();
        assert_eq!(&back, map);
        let old: temporalize::QueueMap =
            serde_json::from_value(json!({"byModel": {}, "byQueue": {}})).unwrap();
        assert!(old.by_function.is_empty());
    }

    #[tokio::test]
    async fn a_function_runs_as_the_caller_in_one_transaction() {
        let t = functions(engine(Options::default().resolve_permission(permission_for)).await);
        seed(&t).await;

        // member 7 owns two of the three: the scope applies inside
        let mine = t
            .run(
                Op::Function,
                &Request::function("board.count_mine", member(7)),
            )
            .await
            .unwrap();
        assert_eq!(mine, json!(2));

        // both creates commit together ...
        t.run(Op::Function, &Request::function("board.add_two", admin()))
            .await
            .unwrap();
        assert_eq!(count_all(&t).await, json!(5));
        // ... or neither does: the second fails, the first is taken back
        let failed = t
            .run(
                Op::Function,
                &Request::function("board.add_two", admin()).input(json!({"fail": "second"})),
            )
            .await;
        assert_eq!(kind(failed), Some(ErrorType::Validation));
        assert_eq!(count_all(&t).await, json!(5));

        // a read function may not write
        let sneaky = t
            .run(Op::Function, &Request::function("board.sneaky", admin()))
            .await;
        assert_eq!(kind(sneaky), Some(ErrorType::Forbidden));
    }

    #[tokio::test]
    async fn unknown_refused_and_read_only_functions() {
        let options = Options::default()
            .read_only(true)
            .authorize_function(|ctx, name| {
                ctx.get("role").and_then(Value::as_str) == Some("admin")
                    || name != "board.count_mine"
            });
        let t = functions(engine(options).await);
        let unknown = t
            .run(Op::Function, &Request::function("board.nothing", admin()))
            .await;
        assert_eq!(kind(unknown), Some(ErrorType::UnknownMethod));
        // refused looks like unknown
        let refused = t
            .run(
                Op::Function,
                &Request::function("board.count_mine", member(7)),
            )
            .await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.kind, Some(ErrorType::UnknownMethod));
        assert!(refused
            .message
            .contains("unknown or not permitted function"));
        // a context is still required
        let anonymous = t
            .run(
                Op::Function,
                &Request::function("board.count_mine", Value::Null),
            )
            .await;
        assert_eq!(kind(anonymous), Some(ErrorType::ContextMissing));
        // read-only refuses a write function, not a read one
        let write = t
            .run(Op::Function, &Request::function("board.add_two", admin()))
            .await;
        assert_eq!(kind(write), Some(ErrorType::Forbidden));
        // a worker only runs the functions its queue hosts
        let elsewhere = t
            .run_on(
                "app.sqlite.Task",
                Op::Function,
                &Request::function("board.count_mine", admin()),
            )
            .await;
        assert_eq!(kind(elsewhere), Some(ErrorType::UnknownMethod));
        assert_eq!(
            t.run_on(
                "app.functions",
                Op::Function,
                &Request::function("board.count_mine", admin())
            )
            .await
            .unwrap(),
            json!(0)
        );
    }

    #[tokio::test]
    async fn after_hooks_see_every_call_and_its_outcome() {
        let seen: Arc<Mutex<Vec<Completion>>> = Default::default();
        let log = seen.clone();
        let options = Options::default()
            .resolve_permission(permission_for)
            .validate(|v| async move {
                let mut req = v.request;
                if req.context.get("token").and_then(Value::as_str) == Some("root") {
                    req.context = admin();
                    Ok(req)
                } else {
                    Err(Failure::caller(ErrorType::Forbidden, "bad token"))
                }
            })
            .after(move |c| {
                let log = log.clone();
                async move { log.lock().unwrap().push((*c).clone()) }
            });
        let t = functions(engine(options).await);
        let root = json!({"token": "root"});
        t.run(
            Op::Create,
            &Request::new("Task", root.clone()).input(json!({"name": "a", "done": false})),
        )
        .await
        .unwrap();
        t.run(Op::Function, &Request::function("board.count_mine", root))
            .await
            .unwrap();
        let _ = t
            .run(Op::Count, &Request::new("Task", json!({"token": "nope"})))
            .await;

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        // the request as the hooks left it: the verified context
        assert_eq!((seen[0].op, seen[0].mutating), (Op::Create, true));
        assert_eq!(seen[0].request.context, admin());
        assert!(seen[0].validated);
        assert!(seen[0].outcome.is_ok());
        assert_eq!((seen[1].op, seen[1].mutating), (Op::Function, false));
        assert_eq!(seen[1].request.method.as_deref(), Some("board.count_mine"));
        assert_eq!(seen[1].outcome, Ok(json!(1)));
        // a refused call is seen too, with what it came with (not
        // validated: its context is not to be trusted)
        assert!(seen[1].validated);
        assert!(!seen[2].validated);
        assert_eq!(seen[2].request.context, json!({"token": "nope"}));
        assert_eq!(
            seen[2].outcome.as_ref().unwrap_err().kind,
            Some(ErrorType::Forbidden)
        );
    }

    /// The commit fence runs in a writing call's own transaction once the
    /// call succeeded, with its origin and result; its refusal rolls the
    /// call back and is the answer. Reads and failed calls never reach it.
    #[tokio::test]
    async fn the_commit_fence_runs_in_the_call_before_its_commit() {
        type Seen = (Op, Option<String>, Value, bool);
        let seen: Arc<Mutex<Vec<Seen>>> = Default::default();
        let log = seen.clone();
        let options = Options::default()
            .resolve_permission(permission_for)
            .commit_fence(move |c| {
                let log = log.clone();
                Box::pin(async move {
                    log.lock().unwrap().push((
                        c.op,
                        c.origin.workflow_id.clone(),
                        c.result.clone(),
                        c.connection.in_transaction(),
                    ));
                    if c.origin.workflow_id.as_deref() == Some("fenced-off") {
                        return Err(Failure::out_of_time());
                    }
                    Ok(())
                })
            });
        let t = functions(engine(options).await);
        let from = |id: &str| temporalize::Origin {
            workflow_id: Some(id.into()),
            ..Default::default()
        };
        let create = |name: &str| {
            Request::new("Task", admin()).input(json!({ "name": name, "done": false }))
        };
        let row = t
            .run_from(from("w1"), Op::Create, create("kept"))
            .await
            .unwrap();
        let refused = t
            .run_from(from("fenced-off"), Op::Create, create("dropped"))
            .await;
        assert_eq!(kind(refused), Some(ErrorType::Unavailable));
        assert_eq!(
            count_all(&t).await,
            json!(1),
            "the refused call rolled back"
        );
        // a function's transaction too; a failed call never reaches it
        t.run_from(
            from("w2"),
            Op::Function,
            Request::function("board.add_two", admin()).input(json!({})),
        )
        .await
        .unwrap();
        let failed = t
            .run_from(
                from("w3"),
                Op::Function,
                Request::function("board.add_two", admin()).input(json!({ "fail": "first" })),
            )
            .await;
        assert_eq!(kind(failed), Some(ErrorType::Validation));
        assert_eq!(count_all(&t).await, json!(3));
        let seen = seen.lock().unwrap();
        let ids: Vec<_> = seen.iter().map(|s| s.1.as_deref().unwrap_or("")).collect();
        assert_eq!(ids, ["w1", "fenced-off", "w2"]);
        assert_eq!(seen[0].0, Op::Create);
        assert_eq!(seen[0].2, row, "the call's result");
        assert!(seen.iter().all(|s| s.3), "inside the call's transaction");
        assert_eq!(seen[2].0, Op::Function);
    }

    /// A call with a deadline answers once its hooks have had what is left
    /// before `deadline - RETURN_MARGIN`; a slower hook goes on in the
    /// background (and finishes), and the committed call is answered as
    /// done, never as timed out. Without a deadline the hook is awaited.
    #[cfg(feature = "temporal")]
    #[tokio::test(flavor = "multi_thread")]
    async fn after_hooks_are_bounded_by_the_deadline() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant, SystemTime};
        let done = Arc::new(AtomicUsize::new(0));
        let d = done.clone();
        let options = Options::default()
            .resolve_permission(permission_for)
            .after(move |c| {
                let d = d.clone();
                async move {
                    if c.op == Op::Function {
                        tokio::time::sleep(Duration::from_secs(4)).await;
                        d.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
        let t = functions(engine(options).await);
        let add = |n: &str| Request::function("board.add_two", admin()).input(json!({ "tag": n }));
        // due in 3.5 s: it may commit (3 s margin), its hook may hold the
        // answer back until 2.5 s
        let origin = temporalize::Origin {
            deadline: Some(SystemTime::now() + Duration::from_millis(3500)),
            ..Default::default()
        };
        let budget = temporalize::hook_budget(origin.deadline, SystemTime::now()).unwrap();
        assert!(
            budget <= Duration::from_millis(2500) && budget > Duration::from_millis(2300),
            "{budget:?}"
        );
        let t0 = Instant::now();
        let out = t.run_from(origin, Op::Function, add("bounded")).await;
        let took = t0.elapsed();
        assert_eq!(out, Ok(json!("ok")), "committed, and answered as done");
        assert!(
            took < Duration::from_millis(3000),
            "answered before the hook finished: {took:?}"
        );
        assert_eq!(done.load(Ordering::SeqCst), 0, "the hook still runs");
        assert_eq!(count_all(&t).await, json!(2), "the call committed");
        // ... and finishes in the background
        let wait = Instant::now();
        while done.load(Ordering::SeqCst) == 0 {
            assert!(
                wait.elapsed() < Duration::from_secs(10),
                "the hook finished"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // no deadline (an in-process call): the hook is awaited
        let t0 = Instant::now();
        t.run(Op::Function, &add("unbounded")).await.unwrap();
        assert!(t0.elapsed() >= Duration::from_secs(4));
        assert_eq!(done.load(Ordering::SeqCst), 2);
    }
}

async fn count_all(t: &Temporalize) -> Value {
    t.run(Op::Count, &Request::new("Task", admin()))
        .await
        .unwrap()
}
