# temporalize-rs specification

This document describes how temporalize-rs **behaves today**: its model of
operations, its guards, its Temporal contract and its public API. The
overview is in the [README](../README.md) and the working rules are in
[AGENTS.md](../AGENTS.md). If this document and the code disagree, the tests
under `tests/` decide.

- **Reference implementation:** gqlize's `packages/temporalize`
  (`@azerothian/temporalize`, github.com/Azerothian/gqlize), and
  `packages/utilize/src/guards.ts` for the guards.
- **Scope:** the crate `temporalize` `0.1.0` on branch `postgis`, over
  ormize-rs pinned at rev `760ad2c` (ormize's `postgis` branch, the rev
  gqlize-rs pins). That covers the
  in-process engine (`Temporalize`), the queue map, the guards, request hooks,
  the `mutate` / `csv` operations that execute writes an ormize
  `MutationPlugin` handed off, and (feature `temporal`) the activities,
  generic workflows, worker registration, `ModelProxy` and the client.
  There is no GraphQL in this crate.
- **Toolchain:** Rust 2021, 1.85 or later. Temporal Rust SDK 1.3
  (`temporalio-sdk`, `-client`, `-common`, `-macros`, `-workflow`).
  `clippy::await_holding_lock` is denied.

## Contents

1. [Core concepts](#1-core-concepts)
2. [Features and modules](#2-features-and-modules)
3. [Operations](#3-operations)
4. [Requests and results](#4-requests-and-results)
5. [Call pipeline](#5-call-pipeline)
6. [Guards](#6-guards)
7. [Reads: scope, hooks and projection](#7-reads-scope-hooks-and-projection)
8. [Writes](#8-writes)
9. [Methods and transforms](#9-methods-and-transforms)
10. [Request hooks and origins](#10-request-hooks-and-origins)
11. [Errors and retryability](#11-errors-and-retryability)
12. [Queues](#12-queues)
13. [The Temporal contract](#13-the-temporal-contract)
14. [Public API reference](#14-public-api-reference)
15. [Invariants](#15-invariants)
16. [Differences from TS temporalize](#16-differences-from-ts-temporalize)
17. [Tests](#17-tests)

---

## 1. Core concepts

| Term | TS temporalize | temporalize-rs |
| --- | --- | --- |
| **Model layer** | an `Ormize` instance | an `ormize::Registry` plus an `ormize::adapter::Pool` |
| **Engine** | the closures `createActivities` builds | `temporalize::Temporalize`: runs one operation in-process (`run`, `run_on`, `run_from`) |
| **Operation** | an activity name suffix (`create`, `findAll`, …) | `temporalize::Op`, one of twelve (§3) |
| **Request** | `{ context, ...args }` | `temporalize::Request`, one struct for every operation (§4) |
| **Context** | the opaque per-call `context` | `Request::context: serde_json::Value`, required to be an object (§6.1) |
| **Permission** | `resolvePermission(context)` → `Permission` | `Options::resolve_permission` → `Option<Arc<dyn ormize::permission::Permission>>`, read through `ormize::permission::Gates` |
| **Scope** | ormize's row scope from `permission.scope` | `ormize::scope::ScopeCx`, built per call |
| **Queue map** | `buildQueueMap` | `temporalize::QueueMap` (model ↔ task queue, plain JSON) |
| **Request hook** | — | `Options::validate`, a list of `ValidateFn` (§10) |
| **Activity** | one per model and operation (`Task.create`) | one per model and operation (`<model-service>.<op>`, e.g. `task.create`, `order-item.findAll`) (§13.1) |
| **Generic workflow** | `createWorkflow`, … | the same names, one per operation (§13.2) |
| **Model proxy** | `createModelProxy(model)` | `temporal::ModelProxy` (§13.4) |
| **Client** | `createTemporalizeClient` | `temporal::TemporalizeClient` (§13.5) |

`Temporalize` is the whole engine. The Temporal half is a thin wrapper: every
activity calls `Temporalize::run_from` with an `Origin` built from the
activity's info, and maps a `Failure` to an `ApplicationFailure` (§11.3).

---

## 2. Features and modules

| Feature | Default | Enables |
| --- | --- | --- |
| `sqlite` | yes | `ormize/sqlite` |
| `postgres` | no | `ormize/postgres` (needed for RLS, §7.4) |
| `temporal` | yes | the `temporal` module and the `temporalio-*`, `futures`, `uuid`, `anyhow` dependencies |

Without `temporal`, `Temporalize` still runs every operation in-process.

| Module | Contents |
| --- | --- |
| `names` | `Op`, `ErrorType`, `Failure`, `SortEntry`, `Request`, `CsvUpload`, `FindAllResult`, `ActivityConfig`, `RetryConfig`, `WireDuration`: the wire contract both halves share |
| `queue` | `Options`, `Origin`, `Validation`, `ValidateFn`, `QueueNameInput`, `QueueNameFn`, `ResolvePermission`, `QueueMap`, `datasource`, `list_models`, `resolve_queue_name`, `build_queue_map` |
| `guards` | the request guards and the projection (§6) |
| `params` | `coerce_transform_params`: a transform's params against its declared args (§9.4) |
| `engine` | `Temporalize` |
| `temporal` | `TemporalizeActivities`, the twelve workflow types, `ModelProxy`, `register`, `TemporalizeClient`, `ClientError`, `activity_options`, `ACTIVITY_TIMEOUT` |

The crate root re-exports `Temporalize`, `ActivityConfig`, `CsvUpload`,
`ErrorType`, `Failure`, `FindAllResult`, `Op`, `Request`, `RetryConfig`,
`SortEntry`, `WireDuration`, `build_queue_map`, `list_models`,
`resolve_queue_name`, `Options`, `Origin`, `QueueMap`, `ValidateFn` and
`Validation`.

---

## 3. Operations

```rust
pub enum Op { Create, FindAll, FindOne, FindByPk, Count, Update, Destroy,
              Select, ClassMethod, InstanceMethod, Mutate, Csv }
impl Op {
    pub const ALL: [Op; 12];
    pub fn as_str(self) -> &'static str;            // "findAll"
    pub fn from_str_name(name: &str) -> Option<Op>;
    pub fn activity(self, model: &str) -> String;   // "order-item.findAll"
    pub fn workflow(self) -> String;                // "findAllWorkflow"
    pub fn mutating(self) -> bool;
}
```

`Op` serializes in camelCase (`"findAll"`), the same string `as_str` returns.

| Op (`as_str`) | Mutating | Engine behaviour | Result |
| --- | --- | --- | --- |
| `create` | yes | gate `mutation` + `create`; input checked (§6.5); writer `create` entry | array of projected rows |
| `findAll` | no | filter / order / pagination guards; scoped list and count | `{ "total": n, "rows": [...] }` |
| `findOne` | no | as `findAll` with limit 1, no count | the first projected row, or `null` |
| `findByPk` | no | `id` required; `where { <pk>: { eq: id } }`, limit 1; no filter or pagination guard | the projected row, or `null` |
| `count` | no | as `findAll` | the count as a JSON number |
| `update` | yes | gate `mutation` + `update`; scoped-mutation, filter and `limit` guards; input checked as an update | array of projected rows |
| `destroy` | yes | gate `mutation` + `delete`; scoped-mutation and filter guards | array of projected rows (the deleted ones) |
| `select` | yes | gated, guarded and scoped as `update`; every `input` key must be a permitted relationship | array of projected rows |
| `classMethod` | yes | `method` required; gate `mutationClassMethods` | whatever the method returns (not projected) |
| `instanceMethod` | no (a transform is checked as a write, §9.2) | `method` and `id` required; transform (params checked against its args) through the update path, else load the row and call the method | transform: the projected row; method: its return value |
| `mutate` | yes | a whole mutation (`create` / `update` / `delete` / `restore` / `select` entries and `apply`), each entry guarded as its single operation and each transform as `instanceMethod` (§8.4) | array of projected rows |
| `csv` | yes | a CSV upload's planned rows and transforms, one operation; gate `mutationCsv`; each row guarded (§8.5) | array of projected rows |

"Mutating" is `Op::mutating()`: `Create`, `Update`, `Destroy`, `Select`,
`ClassMethod`, `Mutate`, `Csv`. A mutating operation is refused when
`Options::read_only` is set (§6.3). `InstanceMethod` is not in the list; a
transform checks `read_only` itself.

---

## 4. Requests and results

### 4.1 `Request`

```rust
#[serde(rename_all = "camelCase")]
pub struct Request {
    pub model: String,                       // resolved case-insensitively
    pub context: Value,                      // required (an object)
    #[serde(rename = "where")] pub where_: Option<Value>,
    pub order_by: Option<Vec<SortEntry>>,    // "orderBy"
    pub limit: Option<Value>,
    pub offset: Option<Value>,
    pub input: Option<Value>,
    pub all: bool,                           // omitted when false
    pub id: Option<Value>,                   // findByPk, instanceMethod
    pub method: Option<String>,              // classMethod, instanceMethod
    pub args: Option<Value>,
    pub mutation: Option<ormize::write::MutationArgs>,  // mutate (wire: §4.4)
    pub csv: Option<CsvUpload>,              // csv (wire: §4.3)
    pub activity_options: Option<ActivityConfig>,  // "activityOptions": the generic workflow's (§13.2)
    pub activity_queue: Option<String>,      // "activityQueue": the generic workflow's activity queue (§13.2)
}
```

- Every operation takes the same struct; fields an operation does not use
  are ignored. All optional fields default when missing and are skipped when
  `None` (and `all` when `false`).
- Builders: `Request::new(model, context)`, then `where_`, `input`,
  `order_by`, `limit(u64)`, `offset(u64)`, `all()`, `id`, `method(name,
  args)`, `mutation(args)`, `csv(upload)`, `activity_options(config)`,
  `activity_queue(queue)`; `Request::function(name, context)`.
- `limit` and `offset` are `Value`s so that a bad value from a caller reaches
  the pagination guard (§6.2) instead of failing deserialization.

### 4.2 `SortEntry`

```rust
#[serde(untagged)]
pub enum SortEntry { Field(String), Directed(String, String) }
```

On the wire: `"name"` or `["name", "DESC"]`, as in TS.

### 4.3 `CsvUpload`

```rust
pub struct CsvUpload {
    pub op: ormize::csv::CsvOperation,               // Create | Update | Delete
    pub rows: Vec<(usize, ormize::csv::RowArgs)>,    // 1-based row number, row args
    pub apply: Option<Map<String, Value>>,           // the upload's transforms
}
impl CsvUpload {
    pub fn new(op, rows) -> Self;                     // apply: None
    pub fn apply(self, apply: Option<Map<String, Value>>) -> Self;
}
impl From<ormize::plugin::CsvCall> for CsvUpload;     // op, rows, apply
```

On the wire it uses TS ormize's names (`CsvOperation`, `CsvRowArgs`) and the
camelCase of the rest of the request:

```json
{ "op": "update",
  "rows": [{ "row": 1, "input": { "name": "a" }, "where": { "id": { "eq": 1 } } }],
  "apply": { "finish": true } }
```

`op` is `"create"`, `"update"` or `"delete"`; a row's `input` and `where`
are omitted when absent; `apply` is omitted when `None`.

### 4.4 `MutationArgs` (ormize)

`{ apply: Option<Map>, create: Vec<Value>, update: Vec<Value>, delete:
Vec<Value>, restore: Vec<Value>, select: Vec<Value> }`. On the wire it is a
gqlize mutation's arguments: every key optional (an absent list is empty),
empty lists and a `None` `apply` omitted. An `update` or `select` entry is
`{ "where": …, "input": …, "limit"?: n, "all"?: true }` (`all` is
temporalize's, §8.4, and is removed before the write); a `delete` or
`restore` entry is a `where` clause. `apply` is the only source of
transforms (ormize no longer reads `args["apply"]`).

### 4.4a `ActivityConfig`

```rust
#[serde(rename_all = "camelCase")]
pub struct ActivityConfig {       // TS ActivityOptions
    pub start_to_close_timeout: Option<WireDuration>,
    pub schedule_to_close_timeout: Option<WireDuration>,
    pub schedule_to_start_timeout: Option<WireDuration>,
    pub heartbeat_timeout: Option<WireDuration>,
    pub retry: Option<RetryConfig>,   // initialInterval, backoffCoefficient,
}                                     // maximumInterval, maximumAttempts, nonRetryableErrorTypes
#[serde(untagged)]
pub enum WireDuration { Millis(f64), Text(String) }  // 1500, "1 minute", "30s", "2h"
impl ActivityConfig {
    pub fn start_to_close(d: Duration) -> Self;
    pub fn check(&self) -> Result<(), Failure>;   // every duration parses, else Validation
}
```

A text duration is `ms`'s format: a number and an optional unit (`ms`,
`s`, `m`, `h`, `d`, `w`, `y` and their long forms, any case; none means
milliseconds). Only the generic workflows read it (§13.2).

### 4.5 Results

Every operation returns `Result<serde_json::Value, Failure>`. `FindAllResult
{ total: u64, rows: Vec<Map<String, Value>> }` is the shape of a `findAll`
result. Row results are projected (§7.3) except where §3 says otherwise.

---

## 5. Call pipeline

`run(op, &req)` is `run_from(Origin::default(), op, req.clone())`.
`run_on(queue, op, &req)` is `run_from` with only `Origin::queue` set.
`run_from(origin, op, req)` does, in this order:

1. **Request hooks.** Each `Options::validate` hook in order gets
   `Validation { op, request, origin }` and returns the request the next step
   sees, or a `Failure` that ends the call (§10).
2. **Hosted-model check** (only when `origin.queue` is set). The (hooked)
   request's model must resolve (step 4's rule) and its queue in the queue
   map must equal `origin.queue`; otherwise `UnknownModel`.
3. **Context guard** (§6.1).
4. **Model resolution.** `Temporalize::resolve(model)`: an empty name is
   unknown; otherwise an exact match, else the first ASCII
   case-insensitive match, among the models `list_models` allows (§12.1).
   No match: `UnknownModel`.
5. **Permission.** `resolve_permission(&context)` when configured, else
   `None`. If `Gates::model(name)` is false, the call fails with the same
   `UnknownModel` failure as an unknown name.
6. **Scope.** `ScopeCx::new(permission, context)` with `on_miss =
   Options::on_scope_miss`, `direct = true` (§8.1), and `filters = true` when
   any registered model declares global filters.
7. **The call's transaction.** With RLS active (§7.4), every call opens
   one with the caller's role and settings, and the scope gets it and the
   RLS identity. Without RLS, a mutating op or an `instanceMethod` opens a
   plain transaction on the pool (TS `transactional`), and the scope gets
   it. Reads without RLS run on the pool.
8. **Dispatch.** A mutating op first passes the read-only guard (§6.3), then
   the operation runs (§7–§9).
9. **Commit or roll back** the call's transaction: commit on success (a
   commit error is returned as a retryable failure), roll back on failure
   (a rollback error is ignored).

The `UnknownModel` message is always `temporalize: unknown or not permitted
model '<request model>'`, whichever of steps 2, 4 and 5 refused it.

`Op::Function` takes the function pipeline (§9.5) after step 1 instead of
steps 2–9. Every call, refused or not, ends with the after-call hooks
(§10.1).

---

## 6. Guards

Every guard failure is a caller error (`Failure::caller`, §11). The guards
live in `temporalize::guards` and are public.

### 6.1 Context — `require_context(&Value)`

- Not a JSON object (including `null` or missing): `ContextMissing`,
  `temporalize: every call requires a 'context' object identifying the
  caller (e.g. { userId, role })`.
- An object with a `transaction` key: `Validation`, `temporalize:
  'context.transaction' is not allowed`.

The context is otherwise opaque. It reaches `resolve_permission`, the scope
(`ScopeCx::context`), the model's `before` / `after` hooks, class and
instance methods (`MethodCall::context`) and the RLS configuration.

### 6.2 Pagination — `pagination(limit, offset)`

`None` or `null` passes. Otherwise the value must be a JSON unsigned integer
(`as_u64`): `limit` ≥ 1, `offset` ≥ 0. Anything else (0, negative,
fractional, a string) is `Validation`: `'limit' must be a positive integer`
/ `'offset' must be a non-negative integer`. `findAll`, `findOne` and
`count` check both; `update` and `select` check `limit`.

### 6.3 Read-only — `writable(read_only)`

With `read_only` set: `Forbidden`, `temporalize: Writes are disabled
(read-only)`. Checked for every mutating op before its own guards, and by a
transform (§9.2).

### 6.4 Scoped mutation — `scoped_mutation(where, all)`

A `where` that is missing, not an object, or an empty object counts as no
filter. No filter and `all == false`: `UnscopedMutation`, `temporalize: A
filter is required for a bulk update/delete. Pass all: true to
intentionally affect every row.` Checked by `update`, `destroy`, `select`,
by every `mutate` `update`, `delete`, `restore` and `select` entry (§8.4),
and by every row of a CSV `update` / `delete` upload (there always with
`all == false`, §8.5).

### 6.5 Input — `input_allowed(gates, model, input, update)`

For each key of the input object:

| Key is | Rule | Failure |
| --- | --- | --- |
| an association | `Gates::relationship(model, key, target)` | `Forbidden`: `relationship '<key>' not allowed for <Model>` |
| not a field | — | `Validation`: `unknown field '<key>' for <Model>` |
| a field | `Gates::field_exposed(ignore_fields, model, key)` and `Gates::input_field(model, key, update)` | `Forbidden`: `field '<key>' may not be written on <Model>` |

An unknown or denied key fails the call; it is never stripped. `input` must
be an object or absent / `null` (absent is an empty object); otherwise
`Validation`, `'input' must be an object`.

### 6.6 Filters — `filter_allowed(gates, model, where, regex)`

Runs on the **caller's** `where` only, before the scope or any hook adds to
it (a scope may filter on fields the caller cannot see). A missing or
non-object `where` passes. For each key:

1. `and` / `or` / `not` (any ASCII case): the value, or each element of an
   array value, is checked recursively.
2. A **relationship quantifier** value is refused (`Forbidden`, `Relationship
   quantifier filters are not allowed in client-supplied where clauses`). A
   quantifier is an object of one or two keys with exactly one of `some`,
   `none`, `every`, `is`, `isNot`, whose value is an object, and at most the
   extra key `__throughScope`.
3. A key is accepted as a **custom operator** when the model declares it in
   `definition.where_operators` or `methods.where_operators`; its value is
   not inspected.
4. Otherwise the key must be a field of the model and
   `Gates::field_exposed` for it; else `Forbidden`, `Unknown or not
   permitted filter field '<key>'`. This applies with no permission too:
   an unknown field is always refused.
5. The field's value is walked recursively: every object key at any depth
   must be an allowed operator, else `Forbidden`, `Unknown or not permitted
   filter operator '<op>' on '<field>'`. Arrays are walked element by
   element; scalars pass.

| Operator set | Members |
| --- | --- |
| `FILTER_VALUE_OPERATORS` | `eq`, `ne`, `gt`, `gte`, `lte`, `lt`, `not`, `is`, `like`, `notLike`, `iLike`, `notILike`, `startsWith`, `endsWith`, `substring` |
| `FILTER_LIST_OPERATORS` | `in`, `notIn`, `contains`, `contained`, `between`, `notBetween`, `overlap`, `adjacent`, `strictLeft`, `strictRight`, `noExtendRight`, `noExtendLeft` |
| `FILTER_REGEX_OPERATORS` (only with `Options::regex_operators`) | `regexp`, `notRegexp`, `iRegexp`, `notIRegexp` |

Anything else, including `col` (a column reference that would compare
against a hidden column), is refused. The rule exists because a row count
is otherwise an oracle for a column the caller may not read.

### 6.7 Order — `order_allowed(gates, model, order)`

Each entry's field must be a field of the model and `field_exposed`; else
`Forbidden`, `Unknown or not permitted order field '<f>'`. The direction is
`ASC` for a bare field, else `ASC` or `DESC` in any case; anything else is
`Validation`. Returns `(field, descending)` pairs. Checked on every scoped
read (§7.1), including `findByPk` and the instance-method load, where the
order is empty.

### 6.8 Mutation gate

`mutation_gate(kind)` (in the engine): `Gates::mutation(model)` false →
`Forbidden`, `mutations not allowed for <Model>`; then
`Gates::mutation_kind(model, kind)` false → `Forbidden`, `<what> not allowed
for <Model>`. Both are checked, as TS does, because no schema omits the
mutation root here. Kinds: `create` → `Create`; `update`, `select`, a
transform → `Update`; `destroy` → `Delete`; `mutate`'s `restore` →
`Restore`; a CSV upload by its operation. `mutate` checks the umbrella
`mutation` gate once before looking at its entries, so even an empty
mutation is gated.

### 6.9 Projection — `project(gates, model, row)`

Keeps a key when it is a field and `field_exposed`, or an association and
`Gates::relationship` allows it. Every other key is dropped. With no
permission, `Gates` allows everything except `ignore_fields`; `id` is
always allowed as a field.

---

## 7. Reads: scope, hooks and projection

### 7.1 The scoped read

`findAll`, `findOne` and `count` run the filter guard and then the scoped
read; `findByPk` and the instance-method load go straight to the scoped
read. The scoped read:

1. Pagination (§6.2), except for `findByPk` and the instance-method load.
2. Order (§6.7).
3. When the scope is active (`ScopeCx::active()`: a permission with a scope,
   or global filters), the read scope `where_for(model, Read)`. A scope that
   denies outright makes the read return no rows and a total of 0.
4. A `ListQuery` with the caller's `where` (a `null` where is none), the
   order, and the limit (the operation's fixed limit, else the request's) and
   offset.
5. The model's `before(Event::Query, { where, limit, offset }, args,
   context)` hook, when defined. It sees the caller's half only; its
   returned `where`, `limit` and `offset` replace the query's (a missing
   `limit` / `offset` keeps the previous one). `args` is the serialized
   request.
6. The scope's `where` is merged in (`ormize::scope::merge_where`).
7. `Reader::list`, and `Reader::count` over the merged `where` when a total
   is wanted (`findAll`, `count`), on the RLS transaction if any.
8. Per row, the model's `after(Event::Output, row, args, context)` when
   defined; a non-object result drops the row.
9. Projection (§6.9), except for the instance-method load.

`count` runs the same list query as `findAll` and returns only the total.

### 7.2 Hidden columns

Filters and order are checked against the field gates (§6.6, §6.7), the
scope is merged after the check, and results are projected. `findByPk`
builds its own `where` on the primary key; the key is the caller's to name,
so the field gate is not applied to it.

### 7.3 Projection points

Rows are projected in `findAll`, `findOne`, `findByPk`, and in the result
of every write op and transform. Class- and instance-method return values
are not projected; an instance method receives the whole, unprojected row
(§9.3).

### 7.4 Postgres row-level security

RLS is active (`Temporalize::rls_active()`) when `Options::rls` is
`Some(RlsConfig)` and the pool's backend is Postgres. No model needs
`options.rls.enabled`: the policies are the database's, and a deployment
that writes them by hand (or through migrations) activates RLS by
configuring it. Then every call runs in one transaction from
`RlsConfig::begin(pool, context)`, which sets the caller's role and
settings; the scope carries the transaction (`ScopeCx::txn`) and
`RlsConfig::identity(context)` (`ScopeCx::rls_identity`, also handed to the
`Reader`). Reads use the transaction's connection; ormize's writer opens
each write as a savepoint inside it. The transaction commits only when the
operation succeeded.

Class methods and instance methods get the call's transaction as
`MethodCall::conn` (a `Pool` wrapping it), so what they read or write runs
as the caller and commits or rolls back with the call. A write the database
refuses without an error (0 rows changed, e.g. an RLS `USING` clause) is
left out of the writer's result, as a row outside the scope is; a create a
`WITH CHECK` clause refuses is a database error (retryable).

Nothing here is session state: the role and settings are per transaction,
and statements outside a call's transaction carry none, so a pool behind a
transaction-mode pooler (ormize's `adapter::transaction_pooling` wrapper,
which runs each such statement in a transaction of its own) behaves the
same. The commit fence runs on the call's transaction either way.

---

## 8. Writes

### 8.1 Direct writes

Every write goes through `ormize::write::Writer` with `keys: RawKeys`,
`scope: Some(&ScopeCx)` and `args` set to the JSON of the call's entries.
The scope always has `direct = true`. ormize's writer hands a write to the
registry's `MutationPlugin` when the plugin `claims` the model **unless**
`direct` is set; temporalize is the executor of handed-off writes, so it
must never hand one off again. This holds for `mutate`, `csv` and every
single-entry write (`create`, `update`, `destroy`, `select`, transforms).

### 8.2 Single-entry writes

| Op | `MutationArgs` | `args` handed to hooks |
| --- | --- | --- |
| `create` | `create: [input]` | `{ "create": [input] }` |
| `update` | `update: [{ where, input, limit? }]` | `{ "update": [entry] }` |
| `select` | `select: [{ where, input, limit? }]` | `{ "select": [entry] }` |
| `destroy` | `delete: [where]` | `{ "delete": [where] }` |

A missing `where` is written as `{}` (permitted only with `all: true`,
§6.4). The rows the writer returns are projected.

Guard order: `create` — gate, input object, input check. `update` /
`select` — gate, scoped mutation, filter, `limit`, input object, then the
input check (`update`) or the relationship-only check (`select`: every key
must be an association the role may reach, else `Forbidden`, `select takes
relationship verbs only; '<key>' is not a permitted relationship of
<Model>`). `destroy` — gate, scoped mutation, filter.

Scope effects are ormize's: a create is stamped with the caller's scope
values, and an update outside the caller's rows matches nothing (the
result is `[]`). A scope refusal surfaces as an ormize error whose message
starts `Not permitted:` and is mapped to `Forbidden` (§11.2).

### 8.3 Atomicity

Every mutating call runs in one transaction (§5 step 7): the RLS
transaction, or a plain one on the pool. ormize's writer runs each entry
in a savepoint inside it, and the first error rolls the whole call back:
nothing of a failed `mutate`, `csv` or class method stays written, so a
retried activity starts from a clean slate. Reads without RLS run outside
any transaction. A call with a deadline (`Origin::deadline`, set for every
activity) commits only while `now + COMMIT_MARGIN` is before it; later it
rolls back and fails with `Unavailable` (§13.7).

### 8.4 `mutate`

Executes a whole mutation as an ormize `MutationPlugin` handed it off.
`Request::mutation` is required (`Validation`, `'mutation' is required`).
Before writing:

1. The umbrella gate `Gates::mutation(model)` (`Forbidden`, `mutations not
   allowed for <Model>`).
2. At least one entry (`Validation`, `'mutation' has no entries`).
3. `Request::all` only on a mutation of one entry (`Validation`, `'all'
   applies to a mutation of one entry; put "all": true on each update /
   select entry instead`), so it never opts entries the caller did not mean
   out of the filter rule.
4. Each entry, guarded as its single operation would be:

| Entries | Checks |
| --- | --- |
| each `create` | gate `Create`; the entry is an object (`Validation`, `a create entry must be an object`); input check (create) |
| each `update` | gate `Update`; an object; scoped mutation on its `where` with its own `all` (else `Request::all`); filter on its `where`; `limit` positive; its `input` (default `{}`) an object passing the input check (update) |
| each `select` | gate `Update`; as `update`, except that the input must be relationship verbs on relationships the role may reach (§8.2) |
| each `delete` | gate `Delete`; scoped mutation (with `Request::all`) and filter on the entry |
| each `restore` | gate `Restore`; scoped mutation (with `Request::all`) and filter on the entry |
| `apply` | each key a transform (§9.2) of the model (else `UnknownMethod`), `Gates::mutation_instance_method` (else `Forbidden`), its params checked against its declared args (§9.4, else `Validation`); the checked params replace the given ones |

An entry's `all` must be a boolean (`Validation`) and is removed from the
entry before the write. Then `Writer::mutate(model, &checked)` runs with
`args` set to the serialized checked mutation, and the returned rows are
projected.

### 8.5 `csv`

Executes a CSV upload's planned rows. `Request::csv` is required
(`Validation`, `'csv' is required`). Before writing:

1. gqlize's CSV gate: a model whose `definition.csv` is `false`, or
   `Gates::mutation_csv(model)` false: `Forbidden`, `CSV uploads not allowed
   for <Model>`.
2. The mutation gate (§6.8) once, for the upload's operation (`Create`,
   `Update`, `Delete`).
3. For each row: an `input` must be an object (`Validation`, `a CSV row's
   input must be an object`) and passes the input check (as an update when
   the op is `Update`); for `Update` / `Delete`, the row's `where` must be a
   non-empty filter (`UnscopedMutation`: a keyless row would match every
   row); a `where` passes the filter guard.
4. The upload's `apply`, checked as `mutate`'s (§8.4).

Then `Writer::write_csv(model, op, rows, apply)` writes every row in one
transaction (a savepoint in the call's), in file order, running the
transforms on every created / updated row; an update or delete row that
matches nothing (outside the scope, or refused by the database) fails the
upload (ormize `CSV_ROW_NO_MATCH`). A refused upload writes nothing.

Errors from `write_csv`: a plain `CsvError` (empty code) goes through the
ormize mapping (§11.2); any coded error becomes `Validation`,
`temporalize: row <n>: <message> (<code>)` (the `row <n>: ` part only when
the error names a row).

---

## 9. Methods and transforms

### 9.1 `classMethod`

1. `method` required, non-empty (`Validation`, `'method' is required`).
2. With `expose_class_methods == false`: `UnknownMethod`.
3. The method must exist in the model's `methods.class`; else
   `UnknownMethod`, `unknown method '<m>' on <Model>`.
4. `Gates::mutation_class_method(model, method)`; else `Forbidden`,
   `class method '<m>' not allowed for <Model>`.
5. Called with `MethodCall { model, method, args, context, row: None, conn,
   registry }`, where `conn` is the call's transaction (§5 step 7). `args`
   is the request's `args` when it is an object, else empty. The return
   value is returned as is; an error rolls back whatever the method wrote.

`classMethod` is mutating, so `read_only` refuses it (as in TS). The
`mutation` / `mutation_kind` gates are not checked.

### 9.2 `instanceMethod`: transforms

`method` is required, then `expose_instance_methods == false` →
`UnknownMethod`, then `id` is required (`Validation`, `'id' is required to
address a <Model> instance`). The method is a **transform** when it is both
declared under `definition.expose.instance_methods.mutations` and
implemented in `methods.transforms`. A transform:

1. `Gates::mutation_instance_method(model, method)`; else `Forbidden`.
2. The read-only guard, then the mutation gate (`Update`).
3. Params: an absent, `null` or `false` `args` becomes `true` (scheduling
   the activity is itself the ask); the params are then checked against
   the transform's declared args (§9.4); a refusal is `Validation`,
   `temporalize: <Model>.<method>: <reason>`.
4. Runs as an update `{ where: { <pk>: { eq: id } }, input: {}, limit: 1 }`
   with `apply: { <method>: params }`, so the write is persisted and scoped.
5. No row returned: `NotFound`, `<Model> '<id>' not found`. Otherwise the
   first row, projected.

### 9.3 `instanceMethod`: other methods

Any other name must exist in `methods.instance` (else `UnknownMethod`) and
pass `Gates::query_instance_method` (else `Forbidden`). The row is loaded by
primary key through the scoped read (§7.1) without projection; none found
is `NotFound`. The method is called with `row: Some(row)`, the object
`args`, the context and the call's transaction, and its return value is
returned as is.

### 9.4 Transform params — `params::coerce_transform_params`

utilize `coerceTransformParams`, over the `args` of the transform's
`expose.instanceMethods.mutations` declaration (`ExposedMethod::args`,
GraphQL type strings). Used by `instanceMethod`, `mutate`'s `apply` and the
CSV upload's `apply`.

- `null` and `false` mean "not asked for" and pass as given.
- No declared args: `true` or `{}` become `true`; anything else is refused
  (`<name>: takes no arguments`).
- Declared args: `true` is read as `{}`; anything other than an object is
  refused (`expected an object`); a non-null key that is not declared is
  refused (`unknown argument "<k>"`); a missing `!` arg is refused
  (`<name>.<arg>: is required`); every value is coerced by its type: `!`
  refuses `null`; a list takes an array (a single value becomes a list of
  one), item by item; `Int` (a 32-bit integer), `Float`, `String`,
  `Boolean` and `ID` (a string, or an integer turned into its string) as
  GraphQL coerces variables. Any other named type (a custom scalar, an
  enum, an input object) is not known without a schema and passes as
  given; an arg typed as a model is refused (`has no input type to check
  it against`).

---

### 9.5 Functions

```rust
impl Temporalize { pub fn function(self, f: Function) -> Result<Self, Failure>;
                   pub fn functions(&self) -> impl Iterator<Item = &Function>; }
impl Function { pub fn read(name, handler) -> Self; pub fn write(name, handler) -> Self;
                pub fn on_queue(self, queue) -> Self; }
pub trait FunctionHandler: Send + Sync + 'static {
    fn call<'a>(&'a self, cx: &'a FunctionCx<'a>, input: Value) -> FunctionFuture<'a>;
}   // any `Fn(&FunctionCx, Value) -> FunctionFuture` closure; `handler(f)` pins one
impl FunctionCx<'_> {
    pub fn name(&self) -> &str; pub fn context(&self) -> &Value; pub fn request(&self) -> &Request;
    pub fn origin(&self) -> &Origin; pub fn permission(&self) -> Option<&Arc<dyn Permission>>;
    pub fn scope(&self) -> &ScopeCx; pub fn registry(&self) -> &Arc<Registry>;
    pub async fn run(&self, op: Op, req: Request) -> Result<Value, Failure>;
}
```

A function is a named call that is not one model operation (a business
rule, a call across several models). Its name is `<service>.<verb>`: a
lowercase kebab-case service (`[a-z][a-z0-9-]*`), a dot, and a verb
starting with a lowercase letter (`[a-z][A-Za-z0-9_]*`). Registration
refuses (`Validation`) a bad name, a name registered twice, and a service
that is a model's (`model_service_name`), whose `<model-service>.<op>`
names the per-model activities own. A read function writes nothing; a write
function is refused by `read_only` (§6.3) and always runs in a transaction.

A call is `Op::Function` with the name in `Request::method`
(`Request::function(name, context)`) and the argument in `Request::input`
(`null` when absent). After the request hooks (§10, with `op =
Op::Function`):

1. **Function lookup.** An unregistered name: `UnknownMethod`
   (`temporalize: unknown or not permitted function '<name>'`).
2. **Hosted-function check** (with `origin.queue`): the function's queue
   must equal it, else the same `UnknownMethod`.
3. **Context guard** (§6.1).
4. **Authorization.** `Options::authorize_function(&context, name)` when
   set; `false` is the same `UnknownMethod` (a refusal does not confirm the
   function exists). Unset: any caller with a context.
5. **Read-only guard** for a write function.
6. **Scope and transaction** as §5 steps 5–7, the transaction opened with
   RLS active for every call, else for a write function.
7. **The handler** with a `FunctionCx`. `FunctionCx::run(op, req)` runs a
   model operation as the caller inside the call: `req.context` is replaced
   by the caller's; the model is resolved and gated as §5 steps 4–5; it
   runs on the call's scope and transaction, with the operation's own
   guards; a read function's `run` of a mutating op fails `Forbidden`;
   `run(Op::Function, …)` fails `Validation` (a function calls another
   through its workflow).
8. **Commit or roll back** as §5 step 9: the function's writes commit
   together or not at all.

---

## 10. Request hooks and origins

```rust
pub struct Origin {
    pub queue: Option<String>, pub namespace: Option<String>,
    pub workflow_id: Option<String>, pub workflow_run_id: Option<String>,
    pub workflow_type: Option<String>, pub activity_type: Option<String>,
}
pub struct Validation { pub op: Op, pub request: Request, pub origin: Origin }
pub type ValidateFn = Arc<dyn Fn(Validation)
    -> Pin<Box<dyn Future<Output = Result<Request, Failure>> + Send>> + Send + Sync>;
impl Options {
    pub fn validate<F, Fut>(self, f: F) -> Self
        where F: Fn(Validation) -> Fut + Send + Sync + 'static,
              Fut: Future<Output = Result<Request, Failure>> + Send + 'static;
}
```

- Hooks run first on every call, before the hosted-model check, the context
  guard and model resolution, in the order they were added; each receives
  the request the previous one returned.
- A hook may rewrite the request, typically replacing a context the
  workflow carried with one it has verified, or refuse it with a `Failure`.
  A refusal should be a caller error so Temporal does not retry it; the
  engine returns whatever the hook returned.
- Because hooks run before the context guard, a hook can supply a context
  for a request that had none.
- The origin: `run` passes an empty `Origin`; `run_on` sets `queue`; an
  activity sets `queue` (the worker's queue), `namespace`, `workflow_id`,
  `workflow_run_id`, `workflow_type` and `activity_type` from its
  `ActivityContext::info()`.
- Workflow input is data anyone who can start a workflow can write. A
  deployment that trusts contexts must verify them here.

### 10.1 After-call hooks

```rust
pub struct Completion { pub op: Op, pub request: Request, pub origin: Origin,
                        pub validated: bool, pub mutating: bool,
                        pub outcome: Result<Value, Failure> }
pub type AfterFn = Arc<dyn Fn(Arc<Completion>) -> Pin<Box<dyn Future<Output = ()> + Send>>
    + Send + Sync>;
impl Options { pub fn after<F, Fut>(self, f: F) -> Self; }   // appends
```

Each `Options::after` hook runs, in order, once per `run_from` call (so
per activity and per in-process `run`), after the call's transaction has
committed or rolled back. `request` is the request as the hooks left it
(the verified context), or as it came when a request hook refused it;
`validated` says which (`true`: every request hook passed it, so a host
can trust the context its hook put there; `false`: refused by a request
hook, the context unverified); `mutating` is the op's (`Op::mutating`), or the function's for
`Op::Function`; `outcome` is what the call returns. A hook cannot change or
undo the call and returns nothing: it records (an audit trail, metrics) and
handles its own failures. Without hooks nothing is cloned. A model
operation run inside a function (`FunctionCx::run`) is part of the
function's call and is not reported on its own. A call with a deadline
(an activity) waits for its hooks only until `deadline - RETURN_MARGIN`;
past that they finish in the background (§13.7), so a hook must not rely
on the call waiting for it.

---

## 11. Errors and retryability

### 11.1 `Failure` and `ErrorType`

```rust
pub struct Failure { pub kind: Option<ErrorType>, pub message: String }
impl Failure {
    pub fn caller(kind: ErrorType, message: impl Into<String>) -> Self;  // non-retryable
    pub fn transient(message: impl Into<String>) -> Self;                // retryable
    pub fn retryable(&self) -> bool;                                     // kind.is_none()
}
```

`Display` is `<ErrorType name>: <message>` for a caller error and the
message otherwise. `Failure` implements `std::error::Error`.

| `ErrorType` | Wire name (`as_str`, serde) | Raised by |
| --- | --- | --- |
| `ContextMissing` | `TemporalizeContextMissing` | §6.1 |
| `UnknownModel` | `TemporalizeUnknownModel` | unknown, denied or not-hosted model (§5); the client for a model with no queue |
| `UnknownMethod` | `TemporalizeUnknownMethod` | §9 |
| `Forbidden` | `TemporalizeForbidden` | read-only, gates, denied fields / operators / quantifiers, scope refusals (`Not permitted:`) |
| `Validation` | `TemporalizeValidation` | `context.transaction`, pagination, order direction, unknown input field, non-object input / entries, missing `id` / `method` / `mutation` / `csv`, coded CSV errors |
| `NotFound` | `TemporalizeNotFound` | §9.2, §9.3 |
| `UnscopedMutation` | `TemporalizeUnscopedMutation` | §6.4 |
| `Unavailable` | `TemporalizeUnavailable` | not a refusal: the call ran out of time (§13.7); nothing was written unless its commit was already running at the deadline (§13.7), the caller may try again (`Failure::out_of_time`, message `OUT_OF_TIME`). `Failure::refused` / `ClientError::refused` are true for every other kind |

### 11.2 ormize errors

An `OrmError` whose message starts with `Not permitted:` (ormize's scope
denial and scope escape errors) becomes `Forbidden` with that message.
Every other `OrmError` — the database, the adapter, a hook, a method, the
RLS transaction, a commit — is `transient` (retryable). Guards never wrap
database errors as caller errors. The one other mapping is the CSV one in
§8.5.

### 11.3 Activities

A caller error becomes an `ApplicationFailure` with `type_name` set to the
`ErrorType` wire name and `non_retryable(true)`; a transient failure becomes
an `ApplicationFailure` with no type and default retryability, so the
activity's retry policy applies. The message is the `Failure` message.

### 11.4 `ClientError`

```rust
pub struct ClientError { pub kind: Option<ErrorType>, pub message: String, /* lost */ }
impl ClientError {
    pub fn from_failure(e: &IncomingError) -> Self;
    pub fn new(kind: Option<ErrorType>, message: impl Into<String>) -> Self; // not lost
    pub fn lost_track(message: impl Into<String>) -> Self;                     // lost
    pub fn out_of_time() -> Self;
    pub fn refused(&self) -> bool;
    pub fn lost(&self) -> bool;
}
impl ErrorType { pub const ALL: [ErrorType; 8]; pub fn from_name(&str) -> Option<ErrorType>; }
```

`TemporalizeClient::run` maps a workflow failure (`WorkflowGetResultError::
Failed`) with `from_failure`: it walks the decoded failure chain (workflow
→ activity → application failure) through `IncomingError::cause`; `kind` is
the innermost `ApplicationFailure` whose **type** is an `ErrorType` wire
name (`ErrorType::from_name`), and `message` the innermost failure's
message (the guard's own wording). Nothing is read from error text. A
chain with a `TimeoutFailure` and no typed application failure (an
activity no worker picked up, or one that ran past its timeout), and a
workflow that timed out (`WorkflowGetResultError::TimedOut`, the execution
timeout of §13.7), are `ClientError::out_of_time()` (`Unavailable`). Any
other result error (cancelled, terminated, …) and every start
error is `kind: None` with the error's `Display`.

`ClientError::lost()` tells a workflow the client lost track of from the
workflow's own outcome. It is true for every start error (the server may
have started the workflow and the reply was lost: a start error is never
reported as a refusal or as the workflow's failure) and for a result error
that is not the workflow's outcome (`!WorkflowGetResultError::
is_workflow_outcome()`: a transport or server error while waiting,
`NotFound`, a result that could not be decoded); `kind` is then `None`.
Such a workflow may have run, may still run until its execution timeout
(§13.7: a bounded call terminates it when it loses track of it while
waiting, best effort), or never ran: a host that must answer truthfully
asks its commit fence (§13.7). It is false for a failure, the timeout,
cancellation, termination, continue-as-new, and the errors raised before
contacting the server. Before starting, a model
missing from the queue map is `kind: Some(UnknownModel)`, `temporalize: no
task queue for model '<model>'`, and a request whose `activity_options` do
not parse is `kind: Some(Validation)`; neither contacts the server.

---

## 12. Queues

### 12.1 Models

`list_models(registry, options)`: every key of `registry.models`, in
registry order, filtered by `Options::models` when set. Only these models
get queues and resolve (§5).

TS leaves out the join models ormize generates for a plain
`belongsToMany` (`definition.generated`). ormize-rs never registers those:
a plain join table is an `Association::join` (`JoinTable`), not a model, so
it gets no queue here either. A join model the app registers itself (a
`through` model) is an ordinary model in both, and gets a queue.

### 12.2 Naming — `resolve_queue_name(model, backend, options)`

1. A `queues` entry for the model wins (`Options::queue(model, queue)`).
2. Else `queue_name(&QueueNameInput { model, datasource })` when set.
3. Else `[queue_prefix, datasource (when include_datasource), model]`,
   dropping absent or empty segments, joined by `queue_separator` (default
   `"."`). The datasource is `datasource(backend)`: `sqlite`, `postgres` or
   `mysql`.

Example: prefix `myapp` on Postgres gives `myapp.postgres.Task`.

### 12.3 `QueueMap`

```rust
#[serde(rename_all = "camelCase")]
pub struct QueueMap {
    pub by_model: BTreeMap<String, String>,       // "byModel": model → queue
    pub by_queue: BTreeMap<String, Vec<String>>,  // "byQueue": queue → models, registry order
    pub by_function: BTreeMap<String, String>,    // "byFunction": function → queue (omitted when empty)
    pub functions_by_queue: BTreeMap<String, Vec<String>>, // "functionsByQueue": sorted
    pub workflow_queue: Option<String>,           // "workflowQueue" (omitted when none, §12.4)
}
impl QueueMap {
    pub fn queue_for(&self, model: &str) -> Option<&str>;  // exact name
    pub fn queue_for_function(&self, function: &str) -> Option<&str>;
    pub fn functions_on(&self, queue: &str) -> &[String];
    pub fn queues(&self) -> Vec<String>;                    // models' and functions', sorted (activity queues)
    pub fn workflow_queue_for<'a>(&'a self, activity_queue: &'a str) -> &'a str;  // §12.4
    pub fn activity_names_for_queue(&self, queue: &str) -> Vec<String>;  // per-model, then functions
    pub fn all_activity_names(&self) -> Vec<String>;
}
```

A function's queue is `Function::on_queue`, else
`Options::default_function_queue()`: `Options::function_queue`, else the
prefix and `functions` joined by the separator (`app.functions`). A map
without the function fields (from an older version) reads as having none.

`build_queue_map` builds both directions; several models may share a queue
through `queues` overrides. `Temporalize::new` builds the map once from the
pool's backend. The map is plain JSON, so a client process needs no
registry and no database. `queue_for` is an exact, case-sensitive lookup.

### 12.4 The workflow queue

`Options::workflow_queue` (`Options::workflow_queue(queue)`, default none)
names one task queue for every generic workflow and `functionWorkflow`
(§13.2), apart from their activities; `build_queue_map` copies it into
`QueueMap::workflow_queue`. With it:

- `TemporalizeClient` (§13.5) starts each workflow on the workflow queue and
  sets `Request::activity_queue` to the model's (or function's) queue from
  the map; the workflow schedules its activity there;
- the workflow queue's worker registers the workflows only
  (`register_workflows`, §13.3) and polls workflow tasks only; each model
  or function queue's worker registers its activities only
  (`register_activities`) and polls activity tasks only. A deployment runs
  any split of these workers over its processes.

Without it (the default, as before), each workflow starts on its
activity's queue and schedules the activity there. `workflow_queue_for(q)`
is the workflow queue, else `q`. A map without the field reads as none.

---

## 13. The Temporal contract

Everything here needs the `temporal` feature.

### 13.1 Activities

`TemporalizeActivities::new(engine: Arc<Temporalize>, queue)` holds the
engine and the queue its worker polls. For every model assigned to `queue` in
the engine's `QueueMap`, it dynamically registers twelve per-model activities
named `Op::activity(model)` (`<model-service>.<op>`, e.g. `task.create`,
`order-item.findAll`), each taking a `Request` and returning
`serde_json::Value`.

- When `Request::model` is omitted on the wire, the activity fills it from the
  activity's bound model; if `Request::model` names a different model, the
  activity fails with `TemporalizeUnknownModel`.
- `Origin::headers` carries JSON-decoded Temporal activity headers into
  `Options::validate` hooks.
- Each activity calls `engine.run_from(origin, op, req)` with the origin of
  §10, so request hooks run and a model the worker's queue does not host is
  refused as `UnknownModel`. Failures map as §11.3.
- Every function on `queue` (§9.5) is also an activity, named after the
  function, taking a `Request` and returning a `Value`. It fills
  `Request::method` with its function's name when absent, refuses a request
  naming another (`UnknownMethod`), and runs `Op::Function`.
  `ModelActivity::function(name)` is its definition for workflow code.

### 13.2 Generic workflows

One workflow per operation, named `Op::workflow()`: `createWorkflow`,
`findAllWorkflow`, `findOneWorkflow`, `findByPkWorkflow`, `countWorkflow`,
`updateWorkflow`, `destroyWorkflow`, `selectWorkflow`,
`classMethodWorkflow`, `instanceMethodWorkflow`, `mutateWorkflow`,
`csvWorkflow` (types `CreateWorkflow`, …, `CsvWorkflow`). Each takes a
`Request` as input, executes its one activity and returns the activity's
`Value`. The activity runs on `Request::activity_queue` when the request
names one (the model's or function's queue, §12.4), else on the workflow's
own task queue; the request is handed on unchanged except that
`activity_queue` is taken out. `functionWorkflow` (`FunctionWorkflow`)
runs the activity of the function named in `Request::method` (missing: a
non-retryable `UnknownMethod`), routed the same way.

The activity options are `temporal::activity_options(req.activity_options)`
(TS `activityOptions`, default `DEFAULT_ACTIVITY_OPTIONS`): without
`activityOptions`, a start-to-close timeout of `ACTIVITY_TIMEOUT` (60 s);
with them, the start-to-close and / or schedule-to-close timeouts given
(60 s start-to-close when neither is), the schedule-to-start and heartbeat
timeouts, and a retry policy from `retry` (unset fields: the SDK's
defaults; `maximumAttempts` 0 is unlimited). Options that do not parse fail
the workflow with a non-retryable `TemporalizeValidation`
`ApplicationFailure`, before any activity runs.

### 13.3 Registration

```rust
pub fn register(opts: &mut WorkerOptions, engine: Arc<Temporalize>, queue: &str,
                activities_only: bool) -> Result<(), WorkflowRegistrationError>;
pub fn register_activities(opts: &mut WorkerOptions, engine: Arc<Temporalize>,
                           queue: &str) -> usize;
pub fn register_workflows(opts: &mut WorkerOptions) -> Result<(), WorkflowRegistrationError>;
```

`register_activities` registers `TemporalizeActivities::new(engine, queue)`
(the queue's per-model activities and functions) and returns how many
there are; with none it registers nothing. `register_workflows` registers
all thirteen generic workflows and nothing else. `register` is
`register_activities`, then, unless `activities_only`, `register_workflows`.
The SDK derives a worker's task types from its registrations: a worker with
only workflows polls only workflow tasks, one with only activities only
activity tasks (and a worker with neither cannot be built). The caller builds the
`WorkerOptions` for `queue`, may register its own workflows on it, and runs
the worker. Workers are `!Send`: run each on a `spawn_blocking` thread
driven by `Handle::block_on` (as `tests/temporal.rs` does). One worker per
queue in `QueueMap::queues()`, plus, with a workflow queue (§12.4), one
for it registering `register_workflows`.

### 13.4 `ModelProxy`

A model's operations from workflow code, with the caller's context on every
call.

```rust
impl ModelProxy {
    pub fn new(model: impl Into<String>, context: Value) -> Self;
    pub fn from_queue_map(map: &QueueMap, model: &str, context: Value) -> Option<Self>;
    pub fn on_queue(self, queue: impl Into<String>) -> Self;
    pub fn options(self, options: ActivityOptions) -> Self;
    pub fn request(&self) -> Request;
    pub async fn run<W>(&self, ctx: &WorkflowContext<W>, op: Op, req: Request)
        -> Result<Value, ActivityExecutionError>;
    // create(ctx, input), find_all(ctx, req), find_by_pk(ctx, id),
    // update(ctx, where, input), destroy(ctx, where),
    // class_method(ctx, method, args), instance_method(ctx, id, method, args)
}
```

- `new` schedules on the workflow's own task queue with a 60 s
  start-to-close timeout. `on_queue` targets the model's queue;
  `from_queue_map` does so from a `QueueMap` (`None` for an unknown model).
- `options` replaces the activity options and keeps the `on_queue` queue
  unless the new options name one.
- `run` overwrites the request's `model` and `context` with the proxy's,
  then executes the operation's activity. The convenience methods build the
  request with `request()` and the matching builders; `find_one`, `count`,
  `select`, `mutate` and `csv` go through `run`.
- The context travels inside each activity's request, so it reaches the
  request hooks and the permission gate on the worker.

### 13.5 `TemporalizeClient`

```rust
impl TemporalizeClient {
    pub fn new(client: temporalio_client::Client, queue_map: QueueMap) -> Self;
    pub fn workflow_id_prefix(self, prefix: impl Into<String>) -> Self;  // default "temporalize-"
    pub fn workflow_queue(self, queue: impl Into<String>) -> Self;       // default: the map's
    pub fn workflow_queue_name(&self) -> Option<&str>;
    pub fn call_timeout(self, timeout: std::time::Duration) -> Self;     // default: none (§13.7)
    pub fn queue_map(&self) -> &QueueMap;
    pub async fn run(&self, op: Op, req: Request, workflow_id: Option<String>)
        -> Result<Value, ClientError>;
}
```

`run` looks up `req.model` with `QueueMap::queue_for` (exact name; for
`Op::Function`, `req.method` with `queue_for_function`, the id naming the
function in place of the model), checks
`req.activity_options` (§4.4a), and starts the operation's generic
workflow: with a workflow queue (the client's, else
`QueueMap::workflow_queue`, §12.4) on it, with `req.activity_queue` set to
the queue looked up; without one on the looked-up queue itself, with
`req.activity_queue` cleared. The id is `workflow_id` or `<prefix><model>-<op>-<uuid v4>`, waits
for its result, and maps errors as §11.4. A stable `workflow_id` lets a
retried call deduplicate. The request's `activity_options` set the
workflow's activity timeouts and retries (§13.2).

### 13.7 Bounded calls

A caller waiting on a call (an HTTP request) must not hang when no worker
polls the queues, and must never be told a call failed that later runs.
`TemporalizeClient::call_timeout(t)`:

1. starts the workflow with execution timeout `t`: the server closes it
   (`TimedOut`) at `t` whether or not a worker ever took it, and a closed
   workflow's tasks are never dispatched afterwards;
2. the generic workflows bound their activity by what is left of that
   timeout less `WORKFLOW_MARGIN` (2 s; `time_left`, `bounded`):
   schedule-to-start, schedule-to-close and start-to-close are each capped
   by it (with less than `MIN_ACTIVITY_TIME` left the workflow fails with
   `Unavailable` at once);
3. every activity hands the engine its deadline (`Origin::deadline`, the
   SDK's activity deadline); a call that writes commits only while
   `now + COMMIT_MARGIN` (3 s) is before it, else it rolls back with
   `Failure::out_of_time` (§8.3). This also holds without a call timeout:
   a call that runs past its start-to-close never commits afterwards;
4. a call that times out is `ClientError::out_of_time()`; if the client
   loses track of the workflow (an RPC error rather than its outcome) it
   terminates it, and the error is `lost()` (§11.4), as is every start
   error.

5. the after-call hooks (§10.1) of a call with a deadline hold its answer
   back at most until `deadline - RETURN_MARGIN` (1 s; `hook_budget`):
   hooks still running then go on in the background on the worker's
   runtime, and the activity returns its outcome. A slow hook never makes
   a committed call look timed out.

So a caller told `Unavailable` finds nothing written, even when workers
start later, with one exception the engine cannot rule out: a commit that
started `COMMIT_MARGIN` before the deadline and was still running when the
server gave up (a stalled database). A host that must answer truthfully in
that case fences the commit: the call records itself in its own
transaction under a key the client knows (the workflow id), and on
`Unavailable`, and on any error that is `lost()` (§11.4) or that is not a
refusal, the client takes the same key; a commit still in flight makes
it wait, a committed one is found, and once the client holds the key no
late commit can succeed. Live tests: `tests/temporal.rs`
`a_call_no_worker_takes_in_time_fails_and_never_runs_later`,
`a_slow_after_hook_never_turns_a_committed_call_into_a_timeout`; engine
test `functions::after_hooks_are_bounded_by_the_deadline`; unit test
`temporal::tests::a_lost_workflow_is_told_from_its_outcome`.

### 13.6 Payloads

| Item | Shape |
| --- | --- |
| Activity input | `Request` JSON (§4.1) |
| Activity output | `Value`: rows, `{ total, rows }`, a number, `null` or a method result (§3) |
| Generic workflow input | `Request` JSON, with `activityOptions` (§4.4a) and `activityQueue` (§12.4) |
| Generic workflow output | the activity's output |
| Failure | `ApplicationFailure`, `type` = `ErrorType` wire name, non-retryable; or untyped and retryable (§11.3) |

---

## 14. Public API reference

```rust
// engine
impl Temporalize {
    pub fn new(registry: Arc<Registry>, pool: Pool, options: Options) -> Self;
    pub fn registry(&self) -> &Arc<Registry>;
    pub fn options(&self) -> &Options;
    pub fn backend(&self) -> Backend;
    pub fn queue_map(&self) -> &QueueMap;
    pub fn resolve(&self, model: &str) -> Option<&str>;
    pub fn rls_active(&self) -> bool;     // Options::rls set and the pool is Postgres
    pub async fn run(&self, op: Op, req: &Request) -> Result<Value, Failure>;
    pub async fn run_on(&self, queue: &str, op: Op, req: &Request) -> Result<Value, Failure>;
    pub async fn run_from(&self, origin: Origin, op: Op, req: Request) -> Result<Value, Failure>;
    pub fn function(self, f: Function) -> Result<Self, Failure>;   // §9.5
    pub fn functions(&self) -> impl Iterator<Item = &Function>;
}
```

`Pool` is `ormize::adapter::Pool`, e.g. `ormize::adapter::sea_orm::pool(conn)`.

### 14.1 `Options` (TS `TemporalizeOptions`)

| Field | Default | Builder | Meaning |
| --- | --- | --- | --- |
| `queue_prefix: Option<String>` | `None` | `queue_prefix` | first queue segment |
| `queue_separator: String` | `"."` | — | joins segments |
| `include_datasource: bool` | `true` | — | include the backend name |
| `queues: BTreeMap<String, String>` | empty | `queue(model, q)` | per-model override; wins over `queue_name` |
| `queue_name: Option<QueueNameFn>` | `None` | — | full override of naming |
| `models: Option<Vec<String>>` | all | `models(iter)` | allow-list |
| `resolve_permission: Option<ResolvePermission>` | `None` | `resolve_permission(f)` | `Fn(&Context) -> Option<Arc<dyn Permission>>`; without it nothing is gated |
| `read_only: bool` | `false` | `read_only(on)` | refuse every mutating op |
| `expose_class_methods: bool` | `true` | — | `false`: `classMethod` is `UnknownMethod` |
| `expose_instance_methods: bool` | `true` | — | `false`: `instanceMethod` is `UnknownMethod` |
| `regex_operators: bool` | `false` | — | allow the regex filter operators |
| `on_scope_miss: ScopeMiss` | `Silent` | — | what a write the scope denies outright does |
| `rls: Option<RlsConfig>` | `None` | `rls(config)` | Postgres RLS (§7.4): on a Postgres pool, every call runs as the caller |
| `validate: Vec<ValidateFn>` | empty | `validate(f)` (appends) | request hooks (§10) |
| `after: Vec<AfterFn>` | empty | `after(f)` (appends) | after-call hooks (§10.1) |
| `function_queue: Option<String>` | `None` | `function_queue(q)` | functions' default queue (§12.3) |
| `authorize_function: Option<AuthorizeFunction>` | `None` | `authorize_function(f)` | `Fn(&Context, &str) -> bool`: who may call which function (§9.5) |

`resolve_permission` is called once per call. Returning the same `Arc` per
role is recommended for stable identity; nothing is rebuilt per call either
way.

### 14.2 Guards (`temporalize::guards`)

`require_context`, `pagination`, `writable`, `scoped_mutation`,
`filter_allowed`, `order_allowed`, `input_allowed`, `project`, and the
constants `FILTER_VALUE_OPERATORS`, `FILTER_LIST_OPERATORS`,
`FILTER_REGEX_OPERATORS` (§6). `params::coerce_transform_params` (§9.4).

### 14.3 Temporal (`temporalize::temporal`)

`activity_options(Option<&ActivityConfig>) -> Result<ActivityOptions,
Failure>` (§13.2), `ClientError::from_failure` (§11.4), and the items of
§13.

---

## 15. Invariants

1. **Every guard failure is a caller error** (`kind` set, non-retryable);
   database and other ormize errors stay retryable, except an ormize scope
   refusal (`Not permitted:`), which is `Forbidden`.
2. **A model the caller may not see fails exactly like an unknown model**:
   same `ErrorType`, same message, whether it is unknown, gated off by
   `Gates::model`, or not hosted on the worker's queue.
3. **The filter guard sees only the caller's `where`**, before the `before`
   hook and before the scope is merged; the scope may filter on hidden
   fields.
4. **No hidden-field oracle**: filter fields, filter operators and order
   fields are checked against the field gates, and every returned row
   (other than method results) is projected.
5. **Request hooks run first**, before the hosted-model check, the context
   guard and model resolution, on every path (`run`, `run_on`, activities).
6. **A context is required** and may not carry `transaction`.
7. **Writes are direct**: the scope of every call has `direct = true`, so a
   registry `MutationPlugin` never receives a write temporalize executes.
8. **Bulk writes are scoped**: an `update`, `destroy`, `select`, or a
   `mutate` `update` / `delete` / `restore` / `select` entry with no filter
   needs `all: true` for that entry; a CSV update / delete row always needs
   its keys.
9. **Input is never silently stripped**: an unknown or denied input key
   fails the call.
10. **`read_only` refuses every mutating operation and every transform**;
    reads and non-transform instance methods still run.
11. **A call is one transaction**: with RLS every call, without RLS every
    mutating call and instance method; committed only on success. Methods
    get that transaction as their connection.
12. **Workers are `!Send`**: they run on `spawn_blocking` threads driven by
    `Handle::block_on`, never `tokio::spawn`.
13. **A `mutate` entry passes its single operation's guards**, and every
    transform (`instanceMethod`, `apply` in `mutate` or `csv`) passes the
    transform gate and has its params checked against its declared args.
14. **A function is one call**: it runs after the request hooks and the
    context guard, a refused function fails exactly like an unknown one,
    and the model operations it runs are the caller's (gates, scope) in its
    one transaction; a read function writes nothing.
15. **After-call hooks see every call** once, refused ones included, after
    its transaction has ended, and cannot change its outcome.

---

## 16. Differences from TS temporalize

| TS temporalize | temporalize-rs | Why |
| --- | --- | --- |
| One activity per model and operation: `Task.create`, `Task.classMethods.<m>`, `Task.instanceMethods.<m>`. | One activity per operation, `temporalize.<op>`; the request carries `model` (and `method`). A worker refuses a model its queue does not host. | The Rust SDK registers activities by compile-time name; models come from a registry at run time. |
| Ten operations. | Twelve: adds `mutate` and `csv` (and `mutateWorkflow`, `csvWorkflow`) to execute writes an ormize `MutationPlugin` handed off. | Durable execution of plugin-claimed writes. |
| Writes may go through whatever the ORM does. | Every write sets `ScopeCx::direct`, so a mutation plugin never re-takes it. | temporalize is the executor. |
| `validate` (default `true`) checks `input` against Zod schemas, stripping unknown keys. | No Zod. Input is checked key by key against the permission's gates; an unknown or denied key is an error. `Options::validate` is a different thing: request hooks. | No schema layer in ormize-rs. |
| — | Request hooks (`Options::validate`) with an `Origin`. | Verifying contexts carried in workflow input. |
| An unknown filter field is refused through the permission. | An unknown filter or order field is refused even without a permission. | Stricter. |
| Regex operators allowed when the model's adapter offers them. | Allowed only with `Options::regex_operators` (default `false`). | A caller-supplied pattern can be a ReDoS. |
| `transactional` (default `true`) wraps each mutating activity in `orm.transaction()`. | Always on, not an option: every mutating call (and instance method) is one transaction; with RLS (`Options::rls`, Postgres) every call is. | RLS needs the caller's role on the connection. |
| `resolvePermission` may be async. | Synchronous `Fn(&Context) -> Option<Arc<dyn Permission>>`. | |
| `includeRelations` option. | None; projection keeps associations the role may reach. | |
| `expose: { classMethods, instanceMethods }` controls which activities exist. | `expose_class_methods` / `expose_instance_methods`; when off, the call fails with `UnknownMethod`. | Activities are fixed. |
| A transform's `args` are checked against its declared args (`coerceTransformParams`), else `TemporalizeValidation`. | The same (`params::coerce_transform_params`), also for `mutate` / `csv` `apply`. Types beyond the built-in scalars pass unchecked (no schema here). | |
| A non-transform instance method is whatever function the loaded row has. | It must be registered in the model's `methods.instance`. | |
| `findByPk` with no `id` queries `eq: undefined`. | `Validation`, `'id' is required`. | |
| A `ThroughInputError` becomes `Forbidden`. | An ormize error starting `Not permitted:` becomes `Forbidden`; CSV coded errors become `Validation`. | |
| Join models ormize generated get no activities. | The same: ormize-rs never registers a plain join table as a model (§12.1). | |
| Generic workflows take `activityOptions` in their input. | The same (`Request::activity_options`, §13.2); `ModelProxy::options` in app workflows. | |
| — | `ClientError` carries the `ErrorType` from the failure's type (§11.4). | |
| `createWorkers` builds and runs one worker per queue (`onlyQueues`, `workflowsPath`, …). | `register` adds the activities and workflows to a `WorkerOptions` the app builds and runs. | Rust SDK worker model. |
| `createTemporalizeClient(client, orm or map).model("Task").create(...)`, plus `start` (fire-and-forget) and `workflowOptions`. | `TemporalizeClient::new(client, map).run(op, req, workflow_id)`, which always waits; no start-only call, no extra workflow options. | |
| Context passed to `orm.runWithContext`. | Context passed to `ScopeCx`, hooks, methods and the RLS configuration. | No ambient store. |

Kept as TS: workflow names for the ten shared operations, `activityOptions`
in generic workflow input, transform params checking, queue naming,
`QueueMap` (`byModel`, `byQueue`), `ErrorType` wire names, non-retryable
caller errors, the context rule (required object, no `transaction`), the
umbrella `mutation` gate, unknown-as-denied models, the transform semantics
(through the update path's `apply`, gated by `mutationInstanceMethods`,
`read_only` and the update gate), `classMethod` as a mutating op, and the
caveats: activities are at-least-once (pass a stable workflow id or enforce
an idempotency key), and a transaction spans one activity at most (across
activities it is a saga).

---

## 17. Tests

`tests/engine.rs` runs the engine in-process on an in-memory SQLite
database (one connection) with a `Task` model (`id`, `name`, `done`,
`ownerId`, `secret`; hasMany `notes`), a class method `shout`, a class
method `ghost` (writes through its connection, then fails), an instance
method `label`, a transform `finish` (no args) and a transform `rename`
(`to: String!`), and a `Note` model (`id`, `text`, `taskId`) whose `before`
query hook hides `hidden` notes and whose `after` output hook drops `drop`
notes and upper-cases the rest. Its role-based permission: `member` reads
and writes only tasks it owns (`ownerId`) and never sees `secret`; `admin`
sees everything; `nobody` is denied the model; `noFinish`, `noCsv`,
`noMutations` and `noNotes` are denied the `finish` transform, CSV
uploads, mutations, and the `notes` relationship.

| Test | Covers |
| --- | --- |
| `queues_are_per_model` | default naming (`app.sqlite.Task`) and a `queues` override in `by_queue` |
| `reads_write_and_count` | case-insensitive model names, `findAll` with order and limit, `findOne`, `findByPk`, `count`, `update`, `destroy` |
| `the_context_is_required` | `ContextMissing` for a `null` context, `Validation` for `context.transaction` |
| `unknown_and_denied_models_look_the_same` | unknown model, a model gated off, and a model not hosted by the queue all fail `UnknownModel`; the hosting queue succeeds |
| `filters_and_orders_cannot_reach_hidden_fields` | the filter oracle cases: a hidden field, nested under `or`, a `col` reference, a quantifier, a regex operator, a hidden order field (all `Forbidden`), and `limit: 0` (`Validation`) |
| `scopes_and_projection_apply` | the read scope, projection, a create stamped with the caller, a hidden input field refused, an update outside the scope matching nothing |
| `bulk_writes_need_a_filter_or_all` | `UnscopedMutation` for `update` and `destroy`; `all: true` updates every row |
| `read_only_refuses_writes` | `read_only` refuses `create`, `count` still runs |
| `methods_and_transforms` | a class method, an instance method seeing the whole row, a transform persisting its write, `NotFound`, `UnknownMethod` |
| `hooks_can_rewrite_or_refuse_a_request` | a hook swapping a token for a verified context, refusing a forged one, running before the context guard and before the queue check, and the `Origin` it sees |
| `a_whole_mutation_runs_directly_even_when_a_plugin_claims_the_model` | `mutate` with a plugin that claims every model: written directly and scoped; a hidden field refused; an unscoped update entry refused |
| `a_csv_upload_runs_directly_and_each_row_is_guarded` | `csv` create rows written and scoped; a hidden column in any row refuses the whole upload and nothing is written |
| `mutate_entries_pass_their_single_op_guards` | the `mutate` wire form (absent lists); unscoped `restore` and `select` entries; a scalar `select` input; an update `limit: 0`; a hidden field in a `delete` filter; `apply` refused by the transform gate, for an unknown transform and for bad params, and run when allowed; the umbrella gate on an empty mutation, and an empty mutation refused; `Request::all` refused over several entries, a per-entry `all` staying in the caller's scope, and `Request::all` on a single entry |
| `a_failed_write_leaves_nothing_behind` | a `mutate` whose second entry fails in the writer rolls back its first |
| `select_runs_relationship_verbs_on_the_matched_rows` | `select` linking a note with `add`; a scalar input, a denied relationship and a missing filter refused; outside the caller's scope it matches nothing |
| `read_hooks_see_the_callers_half_and_shape_rows` | the `before` query hook's filter (merged with the caller's, applied to the total) and context; the `after` hook dropping and reshaping rows |
| `transform_params_are_checked_against_their_args` | a wrongly typed arg, a missing required arg, args to a transform that takes none (all `Validation`), a valid call, and the transform gate |
| `methods_run_in_the_calls_transaction` | a class method's write is rolled back with its failed call (and shares the single connection without deadlock) |
| `csv_uploads_check_their_gate_keys_and_transforms` | the CSV wire form (and its round trip); `mutationCsv` refused; a keyless update row (`UnscopedMutation`); the upload's `apply` reaching the writer, and gated; a row matching nothing failing as `CSV_ROW_NO_MATCH` (`Validation`) |
| `functions::names_are_checked_and_queued` | bad function names, a model's service, a name registered twice (all refused) |
| `functions::the_queue_map_lists_functions` | the default `app.functions` queue and `on_queue`; `functions_on`, `queues`, the activity names; the map's JSON round trip, and an old map without function fields |
| `functions::a_function_runs_as_the_caller_in_one_transaction` | the caller's scope inside a function; two creates committing together, or neither when the second step fails; a read function's write refused (`Forbidden`) |
| `functions::unknown_refused_and_read_only_functions` | an unknown function and a refused one failing alike (`UnknownMethod`); `ContextMissing`; `read_only` refusing a write function only; the hosted-function check by queue |
| `functions::after_hooks_see_every_call_and_its_outcome` | after-call hooks on a create, a function and a refused call: the verified request (or the one refused), `op`, `mutating`, `outcome` |
| `functions::after_hooks_are_bounded_by_the_deadline` | a call with a deadline answers before `deadline - RETURN_MARGIN` with its outcome while its slow hook goes on and finishes in the background; without a deadline the hook is awaited |
| `switches_expose_and_regex` | `expose_class_methods` / `expose_instance_methods` off (`UnknownMethod`); `regex_operators` on passes the guard |
| `generic_workflows_take_activity_options` (feature `temporal`) | the default 60 s start-to-close; `activityOptions` from the wire (text and millisecond durations, retries); a bad duration (`Validation`) |

`src/params.rs` unit tests cover `coerce_transform_params` (§9.4).

`tests/rls.rs` (feature `postgres`) runs against a real Postgres. It reads
`TEMPORALIZE_PG_URL` (`postgres://user:pass@host:port`, a role that may
create databases and roles) and skips with a note without it; it creates a
database and a role of its own and drops both afterwards. Its one test,
`the_database_enforces_the_callers_rows`, writes the policy by hand with no
model declaring `options.rls`, and checks: `rls_active()`; each user's
`findAll` total; an update of another user's row matching nothing; a
create the policy's `WITH CHECK` refuses failing retryably; and a class
method and an instance method counting rows through `MethodCall::conn` as
the caller.

`tests/temporal.rs` (feature `temporal`) runs against a real Temporal
server. It reads `TEMPORAL_ADDRESS` and `TEMPORAL_NAMESPACE` (default
`default`) and skips with a note without the address; use a namespace of
your own and delete it afterwards. Its one test,
`operations_run_as_workflows_on_the_models_queue`, starts a worker on a
`spawn_blocking` thread with `register` plus an app workflow
(`addNotesWorkflow`) and checks: `create` and `findAll` through
`TemporalizeClient`; a caller error (a `col` filter, `Forbidden`; no context,
`ContextMissing`) arriving with its `ErrorType` and the guard's message;
`activityOptions` honoured, refused by the client when they do not parse,
and refused by the workflow itself when started directly; an app workflow
passing its context through `ModelProxy` to each activity, with hook
origins carrying the workflow id, workflow type and queue; a `mutate`
through the client; a function (`notes.add_pair`, two creates and a
count) run through `functionWorkflow` on its queue, and an unknown one
failing `UnknownMethod`; and a hook refusing a forged context failing the
workflow with `TemporalizeForbidden`.

Not covered by a test: custom where operators, `on_scope_miss`, CSV create
errors beyond the input check, and the retry policy's effect on a real
server.

Checks (AGENTS.md): `cargo fmt --all --check`, `cargo clippy --all-targets
-- -D warnings` (and with `--no-default-features --features sqlite`, and
with `--features postgres`), `cargo test` (and `--features postgres` with
`TEMPORALIZE_PG_URL`, and with the Temporal env).
