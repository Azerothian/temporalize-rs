# temporalize-rs

A Rust port of [gqlize](https://github.com/Azerothian/gqlize)'s
`packages/temporalize`: [Temporal](https://temporal.io) activities, generic
workflows, per-model task queues and a client, generated from an
[ormize-rs](https://github.com/Azerothian/ormize-rs) registry. No GraphQL: it
drives the same model layer [gqlize-rs](https://github.com/Azerothian/gqlize-rs)
does, so reads, writes, hooks, permission gates and row scopes agree.

```rust
use std::sync::Arc;
use temporalize::{Op, Options, Request, Temporalize};

let engine = Arc::new(Temporalize::new(
    Arc::new(models.registry()?),
    ormize::adapter::sea_orm::pool(db),
    Options::default()
        .queue_prefix("myapp")
        .resolve_permission(|ctx| permission_for_role(ctx)),
));

// in-process
engine.run(Op::Create, &Request::new("Task", ctx).input(json!({"name": "alpha"}))).await?;

// a worker per queue (`myapp.postgres.Task`, ...)
temporalize::temporal::register(&mut worker_options, engine.clone(), queue, false)?;

// a client: the operation's workflow on the model's queue
let t = temporalize::temporal::TemporalizeClient::new(client, engine.queue_map().clone());
t.run(Op::FindAll, Request::new("Task", ctx).where_(json!({"done": {"eq": false}})).limit(10), None).await?;
```

## Operations

Twelve: TS temporalize's ten, plus `mutate` and `csv`, which execute the
writes an ormize `MutationPlugin` handed off (each entry or row guarded as
its single operation would be).

| Op | Engine call |
| --- | --- |
| `create` | writer create (input fields checked against `mutationCreateInput`) |
| `findAll` | scoped list + count → `{total, rows}` |
| `findOne` / `findByPk` | scoped list, first row or `null` |
| `count` | scoped count |
| `update` | writer update (`where` required unless `all: true`) |
| `destroy` | writer delete (`where` required unless `all: true`) |
| `select` | relationship verbs on the matched rows, gated as an update |
| `classMethod` | the model's class method (`mutationClassMethods`) |
| `instanceMethod` | a transform (`expose.instanceMethods.mutations`, params checked against its declared args) through the update path's `apply`; any other instance method on the loaded row |
| `mutate` | a whole mutation (`create` / `update` / `delete` / `restore` / `select` entries, `apply`): the umbrella gate, then each entry through its single op's guards and each transform through the transform gate (`Request::mutation`) |
| `csv` | a CSV upload's planned rows and `apply` (`Request::csv`): the `mutationCsv` gate, the op's gate, each row's input / keys / filter, then ormize's `write_csv` in one transaction |

Every request carries a `context` (the caller). Guards, as in TS: context
required (no `context.transaction`); pagination; every filter / order field
must be a real, permitted field and every filter operator on the allow-list
(regex operators only with `regex_operators`); no relationship quantifiers
from callers; scoped bulk writes; `read_only`. Results are projected to the
fields the caller may read. A model the caller may not see fails as unknown.

Caller errors are `Failure`s with an `ErrorType`
(`TemporalizeForbidden`, ...) and become **non-retryable**
`ApplicationFailure`s typed with that name; database errors stay
retryable. `TemporalizeClient` reads the kind back from the failure's type
(`ClientError::kind`), never from its text.

Every mutating call (and instance method) runs in one transaction, which
class and instance methods share through `MethodCall::conn`; a failed call
leaves nothing written. Generic workflows take TS's `activityOptions`
(`Request::activity_options`: timeouts and retries; default a 60 s
start-to-close timeout).

## Contexts through workflows, and request hooks

An app workflow carries the caller's context in its input and hands it to a
`ModelProxy`, which attaches it to every activity it schedules (on the
model's queue):

```rust
let notes = ModelProxy::new("Note", input.context).on_queue(input.queue);
notes.create(ctx, json!({"text": "hi"})).await?;
```

`Options::validate` adds request hooks. They run first on every call (before
the context check, the model lookup and the queue check) with the operation,
the request and its `Origin` (queue, namespace, workflow id / type, activity
type), and return the request to run (e.g. with a verified context in place
of the one the workflow carried) or a `Failure` to refuse it. Workflow input
is data anyone who can start a workflow can write: verify contexts here.

## Functions and after-call hooks

Beyond the model operations, a `Temporalize` can carry named functions
(`<service>.<verb>`, e.g. `invoice.issue`): business logic that runs as the
caller, in one transaction, and calls model operations through
`FunctionCx::run` under the caller's gates and scope. Each is an activity of
its own name on its queue (`Function::on_queue`, else `app.functions`), and
`functionWorkflow` / `TemporalizeClient::run(Op::Function, ...)` call one.

```rust
let engine = Temporalize::new(registry, pool, options).function(Function::write(
    "board.add_two",
    handler(|cx, input| Box::pin(async move {
        cx.run(Op::Create, Request::new("Task", Value::Null).input(input.clone())).await?;
        cx.run(Op::Create, Request::new("Task", Value::Null).input(input)).await
    })),
))?;
```

`Options::authorize_function` decides who may call which (a refusal looks
like an unknown function); `Options::after` hooks see every call and how it
ended, after its transaction (an audit trail). See
[docs/specifications.md](docs/specifications.md) §9.5 and §10.1.

## A workflow queue apart from the activities

By default each generic workflow runs on its model's (or function's) queue,
with its activity. With `Options::workflow_queue`, every workflow runs on
that one queue and schedules its activity on the model's or function's
queue (the client puts it in the request's `activityQueue`):

```rust
let engine = Temporalize::new(registry, pool, Options::default()
    .queue_prefix("app")                 // app.postgres.Task, app.functions
    .workflow_queue("app.workflows"));
// the workflow worker: workflows only (it polls workflow tasks only)
let mut wf = WorkerOptions::new("app.workflows").build();
temporal::register_workflows(&mut wf)?;
// each activity queue's worker: activities only
let mut tasks = WorkerOptions::new("app.postgres.Task").build();
temporal::register_activities(&mut tasks, engine.clone(), "app.postgres.Task");
// starts on app.workflows; the activity runs on app.postgres.Task
TemporalizeClient::new(client, engine.queue_map().clone()).run(Op::Count, req, None).await?;
```

A deployment can then run the workflow worker and any subset of the
activity workers in each process. See
[docs/specifications.md](docs/specifications.md) §12.4 and §13.

## Differences from TS temporalize

- **Activity names.** Like TS temporalize, each model gets its own per-model
  activities on its own task queue (`<model-service>.<op>`, e.g. `task.create`,
  `order-item.findAll`), using lowercase kebab-case service names (`[a-z][a-z0-9-]*`)
  so workflow DSLs can call and route them directly by model service name.
  Callers may omit `model` on the wire (it is inferred from the activity name),
  and workers only register activities for the model(s) hosted on their queue.
  Workflow names match TS (`createWorkflow`, ...).
- **Header forwarding.** `Origin::headers` carries JSON-decoded Temporal
  activity headers into `Options::validate` hooks, so hosts using header-based
  run identity (such as `mw-run-scope` / `mw-run-principal`) can populate
  `Request::context` inside `validate` without trusting workflow input.
- **No Zod.** Input is checked field by field against the permission's input
  gates; an unknown or denied key is an error rather than silently stripped.
- **Stricter filters.** An unknown filter / order field is refused even
  without a permission.
- **Row-level security.** With `Options::rls` on Postgres, each call runs in
  one transaction with the caller's role and settings, methods included. No
  model has to declare `options.rls`: configuring it is enough.
- **Two more operations**, `mutate` and `csv` (and `mutateWorkflow`,
  `csvWorkflow`). A CSV upload travels as `{ "op": "update", "rows": [{
  "row": 1, "input": {...}, "where": {...} }], "apply": {...} }`.

## Behind a Postgres pooler

temporalize keeps no session state: under RLS each call is one transaction
with `set_config(..., true)` and `SET LOCAL ROLE` (ormize's `RlsConfig`), and
the commit fence runs in that same transaction. Behind PgBouncer or Supavisor
in transaction mode, hand it a pool as ormize's
[Postgres poolers](https://github.com/Azerothian/ormize-rs#postgres-poolers-pgbouncer-supavisor)
section describes (for example `ormize::adapter::sea_orm::connect_for_transaction_pooling`,
or any pool wrapped in `ormize::adapter::transaction_pooling`).

## Caveats (as TS)

- Activities are at-least-once: a create that times out after writing is
  retried. Pass a stable workflow id, or enforce an idempotency key.
- Transactions span one activity; across activities it is a saga.

## Tests

```sh
cargo test                       # the engine, on SQLite
TEMPORAL_ADDRESS=localhost:7233 TEMPORAL_NAMESPACE=default cargo test --test temporal
TEMPORALIZE_PG_URL=postgres://postgres:pw@127.0.0.1:5432 cargo test --features postgres --test rls
```

The Postgres test creates (and drops) a database and a role of its own.
[docs/specifications.md](docs/specifications.md) describes the behaviour in
full.

## License

MIT
