//! Running an operation (TS `createActivities`' bodies): the guards, the
//! caller's scope, then ormize's reader / writer. The Temporal activities in
//! [`crate::temporal`] are thin wrappers over [`Temporalize::run_on`].

use std::sync::Arc;

use ormize::adapter::{Backend, Pool, Transaction};
use ormize::model::{Event, MethodCall, Model};
use ormize::permission::{Gates, Permission, ScopeOperation};
use ormize::read::{ListQuery, Reader};
use ormize::scope::{merge_where, ScopeCx};
use ormize::write::{MutationArgs, RawKeys, Writer};
use ormize::{OrmError, Registry};
use serde_json::{json, Map, Value};

use crate::guards;
use crate::names::{ErrorType, Failure, FindAllResult, Op, Request};
use crate::queue::{build_queue_map, list_models, Options, Origin, QueueMap, Validation};

/// gqlize's temporalize over an ormize registry and a connection.
pub struct Temporalize {
    registry: Arc<Registry>,
    pool: Pool,
    options: Options,
    names: Vec<String>,
    queue_map: QueueMap,
}

/// One call's state: the model, the caller's gates and scope.
struct Call<'a> {
    name: &'a str,
    m: &'a Model,
    permission: Option<Arc<dyn Permission>>,
    sc: ScopeCx,
}

impl Call<'_> {
    fn gates(&self) -> Gates<'_> {
        Gates(self.permission.as_deref())
    }
}

/// ormize errors are database or engine errors: retryable, except a scope
/// refusal, which is the caller's.
fn orm(e: OrmError) -> Failure {
    if e.message.starts_with("Not permitted:") {
        Failure::caller(ErrorType::Forbidden, e.message)
    } else {
        Failure::transient(e.message)
    }
}

fn forbidden(message: String) -> Failure {
    Failure::caller(ErrorType::Forbidden, message)
}

impl Temporalize {
    /// Over `registry` and `pool` (`ormize::adapter::sea_orm::pool(conn)`).
    pub fn new(registry: Arc<Registry>, pool: Pool, options: Options) -> Self {
        let names = list_models(&registry, &options);
        let queue_map = build_queue_map(&registry, pool.backend(), &options);
        Temporalize {
            registry,
            pool,
            options,
            names,
            queue_map,
        }
    }

    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    pub fn options(&self) -> &Options {
        &self.options
    }

    pub fn backend(&self) -> Backend {
        self.pool.backend()
    }

    /// Model ↔ queue, for workers and clients.
    pub fn queue_map(&self) -> &QueueMap {
        &self.queue_map
    }

    /// An untrusted model name → a known one (exact, else case-insensitive);
    /// anything else is `None`.
    pub fn resolve(&self, model: &str) -> Option<&str> {
        if model.is_empty() {
            return None;
        }
        self.names
            .iter()
            .find(|n| *n == model)
            .or_else(|| self.names.iter().find(|n| n.eq_ignore_ascii_case(model)))
            .map(String::as_str)
    }

    /// Run `op` for a worker polling `queue`: a model the queue does not host
    /// is refused like an unknown one.
    pub async fn run_on(&self, queue: &str, op: Op, req: &Request) -> Result<Value, Failure> {
        let origin = Origin {
            queue: Some(queue.to_string()),
            ..Default::default()
        };
        self.run_from(origin, op, req.clone()).await
    }

    /// Run `op` for a call from `origin`: the request hooks, then (with a
    /// queue) the hosted-model check, then the operation.
    pub async fn run_from(&self, origin: Origin, op: Op, req: Request) -> Result<Value, Failure> {
        let mut req = req;
        for hook in &self.options.validate {
            req = hook(Validation {
                op,
                request: req,
                origin: origin.clone(),
            })
            .await?;
        }
        if let Some(queue) = &origin.queue {
            let hosted = self
                .resolve(&req.model)
                .is_some_and(|n| self.queue_map.queue_for(n) == Some(queue.as_str()));
            if !hosted {
                return Err(Failure::caller(
                    ErrorType::UnknownModel,
                    format!(
                        "temporalize: unknown or not permitted model '{}'",
                        req.model
                    ),
                ));
            }
        }
        self.run_unhooked(op, &req).await
    }

    /// Run `op` in-process (the request hooks run too).
    pub async fn run(&self, op: Op, req: &Request) -> Result<Value, Failure> {
        self.run_from(Origin::default(), op, req.clone()).await
    }

    async fn run_unhooked(&self, op: Op, req: &Request) -> Result<Value, Failure> {
        guards::require_context(&req.context)?;
        let unknown = || {
            Failure::caller(
                ErrorType::UnknownModel,
                format!(
                    "temporalize: unknown or not permitted model '{}'",
                    req.model
                ),
            )
        };
        let name = self.resolve(&req.model).ok_or_else(unknown)?;
        let m = self.registry.model(name).ok_or_else(unknown)?;
        let permission = self
            .options
            .resolve_permission
            .as_ref()
            .and_then(|f| f(&req.context));
        if !Gates(permission.as_deref()).model(name) {
            // as an unknown model: a denial must not confirm the model exists
            return Err(unknown());
        }
        let mut sc = ScopeCx::new(permission.clone(), req.context.clone());
        sc.on_miss = self.options.on_scope_miss;
        // temporalize executes writes: a mutation plugin on the registry
        // (which may have handed this one off) must not take it again
        sc.direct = true;
        sc.filters = self
            .registry
            .models
            .values()
            .any(|m| !m.definition.options.filters.is_empty());
        let txn = self.begin_rls(&req.context).await?;
        if let Some(t) = &txn {
            sc.txn = Some(t.clone());
            sc.rls_identity = self.options.rls.as_ref().map(|c| c.identity(&req.context));
        }
        let call = Call {
            name,
            m,
            permission,
            sc,
        };
        let out = self.dispatch(op, req, &call).await;
        drop(call);
        if let Some(t) = txn {
            match &out {
                Ok(_) => t.commit().await.map_err(orm)?,
                Err(_) => {
                    t.rollback().await.ok();
                }
            }
        }
        out
    }

    /// Postgres row-level security: one transaction per call, with the
    /// caller's role and settings.
    async fn begin_rls(&self, context: &Value) -> Result<Option<Arc<dyn Transaction>>, Failure> {
        let active = self.pool.backend() == Backend::Postgres
            && self
                .registry
                .models
                .values()
                .any(|m| m.definition.options.rls.as_ref().is_some_and(|r| r.enabled));
        match (&self.options.rls, active) {
            (Some(config), true) => {
                let t = config.begin(&*self.pool, context).await.map_err(orm)?;
                Ok(Some(Arc::from(t)))
            }
            _ => Ok(None),
        }
    }

    async fn dispatch(&self, op: Op, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        if op.mutating() {
            guards::writable(self.options.read_only)?;
        }
        match op {
            Op::FindAll => {
                let (rows, total) = self.find(req, call, None, true).await?;
                Ok(serde_json::to_value(FindAllResult {
                    total: total.unwrap_or(0),
                    rows,
                })
                .unwrap_or_default())
            }
            Op::FindOne => {
                let (rows, _) = self.find(req, call, Some(1), false).await?;
                Ok(rows
                    .into_iter()
                    .next()
                    .map(Value::Object)
                    .unwrap_or(Value::Null))
            }
            Op::FindByPk => {
                let id = self.require_id(call, req)?;
                let by_pk = Request {
                    where_: Some(json!({ &call.m.primary_key: { "eq": id } })),
                    ..Request::new(call.name, req.context.clone())
                };
                // the key is the caller's to name: no field gate on it
                let (rows, _) = self.read(&by_pk, call, Some(1), false, false, true).await?;
                Ok(rows
                    .into_iter()
                    .next()
                    .map(Value::Object)
                    .unwrap_or(Value::Null))
            }
            Op::Count => {
                let (_, total) = self.find(req, call, None, true).await?;
                Ok(json!(total.unwrap_or(0)))
            }
            Op::Create => self.create(req, call).await,
            Op::Update | Op::Select => self.update(op, req, call).await,
            Op::Mutate => self.mutate(req, call).await,
            Op::Csv => self.csv(req, call).await,
            Op::Destroy => self.destroy(req, call).await,
            Op::ClassMethod => self.class_method(req, call).await,
            Op::InstanceMethod => self.instance_method(req, call).await,
        }
    }

    fn require_id(&self, call: &Call<'_>, req: &Request) -> Result<Value, Failure> {
        match &req.id {
            Some(id) if !id.is_null() => Ok(id.clone()),
            _ => Err(Failure::caller(
                ErrorType::Validation,
                format!(
                    "temporalize: 'id' is required to address a {} instance",
                    call.name
                ),
            )),
        }
    }

    fn reader(&self, call: &Call<'_>) -> Reader<'_> {
        let mut r = Reader::new(&self.registry, self.pool.backend());
        r.rls_identity = call.sc.rls_identity.clone();
        r
    }

    fn db<'a>(&'a self, call: &'a Call<'_>) -> &'a dyn ormize::adapter::Connection {
        match &call.sc.txn {
            Some(t) => t.connection(),
            None => &*self.pool,
        }
    }

    /// A caller's list read: guarded, then [`Self::read`].
    async fn find(
        &self,
        req: &Request,
        call: &Call<'_>,
        limit: Option<u64>,
        total: bool,
    ) -> Result<(Vec<Map<String, Value>>, Option<u64>), Failure> {
        guards::filter_allowed(
            call.gates(),
            call.m,
            req.where_.as_ref(),
            self.options.regex_operators,
        )?;
        self.read(req, call, limit, total, true, true).await
    }

    /// The scoped read: the caller's `where`, the `before` hook (which sees
    /// only the caller's half), the read scope merged in, the rows, the
    /// `after` hook per row, and the projection.
    async fn read(
        &self,
        req: &Request,
        call: &Call<'_>,
        limit: Option<u64>,
        total: bool,
        paged: bool,
        project: bool,
    ) -> Result<(Vec<Map<String, Value>>, Option<u64>), Failure> {
        let (req_limit, offset) = if paged {
            guards::pagination(req.limit.as_ref(), req.offset.as_ref())?
        } else {
            (None, None)
        };
        let order = guards::order_allowed(call.gates(), call.m, req.order_by.as_deref())?;
        let scope_where = if call.sc.active() {
            match call
                .sc
                .where_for(&self.registry, call.name, ScopeOperation::Read)
                .map_err(orm)?
            {
                Err(()) => return Ok((Vec::new(), total.then_some(0))),
                Ok(w) => w,
            }
        } else {
            None
        };
        let args = serde_json::to_value(req).unwrap_or_default();
        let mut q = ListQuery {
            where_: req.where_.clone().filter(|w| !w.is_null()),
            order,
            limit: limit.or(req_limit),
            offset,
            ..Default::default()
        };
        if call.m.methods.before.is_some() {
            let params = json!({ "where": q.where_, "limit": q.limit, "offset": q.offset });
            let out = call
                .m
                .before(Event::Query, params, &args, &call.sc.context)
                .map_err(orm)?;
            q.where_ = out.get("where").cloned().filter(|w| !w.is_null());
            q.limit = out.get("limit").and_then(Value::as_u64).or(q.limit);
            q.offset = out.get("offset").and_then(Value::as_u64).or(q.offset);
        }
        q.where_ = merge_where(q.where_.take(), scope_where.as_ref());
        let reader = self.reader(call);
        let db = self.db(call);
        let rows = reader.list(db, call.name, &q).await.map_err(orm)?;
        let count = if total {
            let cq = ListQuery {
                where_: q.where_.clone(),
                ..Default::default()
            };
            Some(reader.count(db, call.name, &cq).await.map_err(orm)?)
        } else {
            None
        };
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let row = if call.m.methods.after.is_some() {
                match call
                    .m
                    .after(Event::Output, Value::Object(row), &args, &call.sc.context)
                    .map_err(orm)?
                {
                    Value::Object(o) => o,
                    _ => continue,
                }
            } else {
                row
            };
            out.push(if project {
                guards::project(call.gates(), call.m, row)
            } else {
                row
            });
        }
        Ok((out, count))
    }

    fn writer<'a>(&'a self, call: &'a Call<'_>, args: Value) -> Writer<'a> {
        Writer {
            registry: &self.registry,
            backend: self.pool.backend(),
            conn: &*self.pool,
            keys: &RawKeys,
            scope: Some(&call.sc),
            args,
        }
    }

    fn mutation_gate(
        &self,
        call: &Call<'_>,
        kind: ormize::permission::MutationKind,
        what: &str,
    ) -> Result<(), Failure> {
        let g = call.gates();
        if !g.mutation(call.name) {
            return Err(forbidden(format!(
                "temporalize: mutations not allowed for {}",
                call.name
            )));
        }
        if !g.mutation_kind(call.name, kind) {
            return Err(forbidden(format!(
                "temporalize: {what} not allowed for {}",
                call.name
            )));
        }
        Ok(())
    }

    fn present(&self, call: &Call<'_>, rows: Vec<Map<String, Value>>) -> Value {
        Value::Array(
            rows.into_iter()
                .map(|r| Value::Object(guards::project(call.gates(), call.m, r)))
                .collect(),
        )
    }

    fn input_object(&self, req: &Request) -> Result<Map<String, Value>, Failure> {
        match &req.input {
            Some(Value::Object(o)) => Ok(o.clone()),
            None | Some(Value::Null) => Ok(Map::new()),
            Some(_) => Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'input' must be an object",
            )),
        }
    }

    async fn create(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        self.mutation_gate(call, MutationKind::Create, "create")?;
        let input = self.input_object(req)?;
        guards::input_allowed(call.gates(), call.m, &input, false)?;
        let args = json!({ "create": [Value::Object(input.clone())] });
        let rows = self
            .writer(call, args)
            .mutate(
                call.name,
                &MutationArgs {
                    create: vec![Value::Object(input)],
                    ..Default::default()
                },
            )
            .await
            .map_err(orm)?;
        Ok(self.present(call, rows))
    }

    /// `update`, and `select` (relationship verbs on the matched rows,
    /// gated and scoped as an update).
    async fn update(&self, op: Op, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        self.mutation_gate(call, MutationKind::Update, op.as_str())?;
        guards::scoped_mutation(req.where_.as_ref(), req.all)?;
        guards::filter_allowed(
            call.gates(),
            call.m,
            req.where_.as_ref(),
            self.options.regex_operators,
        )?;
        let (limit, _) = guards::pagination(req.limit.as_ref(), None)?;
        let input = self.input_object(req)?;
        if op == Op::Update {
            guards::input_allowed(call.gates(), call.m, &input, true)?;
        } else {
            for key in input.keys() {
                let ok = call
                    .m
                    .associations
                    .get(key)
                    .is_some_and(|a| call.gates().relationship(call.name, key, &a.target));
                if !ok {
                    return Err(forbidden(format!(
                        "temporalize: select takes relationship verbs only; '{key}' is not a permitted relationship of {}",
                        call.name
                    )));
                }
            }
        }
        let mut entry = json!({
            "where": req.where_.clone().unwrap_or_else(|| json!({})),
            "input": Value::Object(input),
        });
        if let Some(l) = limit {
            entry["limit"] = json!(l);
        }
        let margs = match op {
            Op::Update => MutationArgs {
                update: vec![entry.clone()],
                ..Default::default()
            },
            _ => MutationArgs {
                select: vec![entry.clone()],
                ..Default::default()
            },
        };
        let args = json!({ op.as_str(): [entry] });
        let rows = self
            .writer(call, args)
            .mutate(call.name, &margs)
            .await
            .map_err(orm)?;
        Ok(self.present(call, rows))
    }

    /// A whole mutation, each entry guarded as its single operation is.
    async fn mutate(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        let Some(m) = &req.mutation else {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'mutation' is required",
            ));
        };
        let regex = self.options.regex_operators;
        let obj = |v: &Value, what: &str| -> Result<Map<String, Value>, Failure> {
            v.as_object().cloned().ok_or_else(|| {
                Failure::caller(
                    ErrorType::Validation,
                    format!("temporalize: a {what} entry must be an object"),
                )
            })
        };
        for c in &m.create {
            self.mutation_gate(call, MutationKind::Create, "create")?;
            guards::input_allowed(call.gates(), call.m, &obj(c, "create")?, false)?;
        }
        for u in &m.update {
            self.mutation_gate(call, MutationKind::Update, "update")?;
            let where_ = u.get("where");
            guards::scoped_mutation(where_, req.all)?;
            guards::filter_allowed(call.gates(), call.m, where_, regex)?;
            let input = u.get("input").cloned().unwrap_or_else(|| json!({}));
            guards::input_allowed(call.gates(), call.m, &obj(&input, "update input")?, true)?;
        }
        for d in &m.delete {
            self.mutation_gate(call, MutationKind::Delete, "delete")?;
            guards::scoped_mutation(Some(d), req.all)?;
            guards::filter_allowed(call.gates(), call.m, Some(d), regex)?;
        }
        for r in &m.restore {
            self.mutation_gate(call, MutationKind::Restore, "restore")?;
            guards::filter_allowed(call.gates(), call.m, Some(r), regex)?;
        }
        for s in &m.select {
            self.mutation_gate(call, MutationKind::Update, "select")?;
            guards::filter_allowed(call.gates(), call.m, s.get("where"), regex)?;
        }
        let args = serde_json::to_value(m).unwrap_or_default();
        let rows = self
            .writer(call, args)
            .mutate(call.name, m)
            .await
            .map_err(orm)?;
        Ok(self.present(call, rows))
    }

    /// A CSV upload's rows, each guarded as its operation is, written in one
    /// transaction.
    async fn csv(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::csv::CsvOperation;
        use ormize::permission::MutationKind;
        let Some(upload) = &req.csv else {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'csv' is required",
            ));
        };
        let regex = self.options.regex_operators;
        let (kind, what) = match upload.op {
            CsvOperation::Create => (MutationKind::Create, "create"),
            CsvOperation::Update => (MutationKind::Update, "update"),
            CsvOperation::Delete => (MutationKind::Delete, "delete"),
        };
        self.mutation_gate(call, kind, what)?;
        for (_, row) in &upload.rows {
            if let Some(input) = &row.input {
                let o = input.as_object().cloned().ok_or_else(|| {
                    Failure::caller(
                        ErrorType::Validation,
                        "temporalize: a CSV row's input must be an object",
                    )
                })?;
                guards::input_allowed(call.gates(), call.m, &o, upload.op == CsvOperation::Update)?;
            }
            if let Some(w) = &row.where_ {
                guards::filter_allowed(call.gates(), call.m, Some(w), regex)?;
            }
        }
        let args = serde_json::to_value(upload).unwrap_or_default();
        let rows = self
            .writer(call, args)
            .write_csv(call.name, upload.op, &upload.rows)
            .await
            .map_err(|e| {
                if e.is_plain() {
                    orm(ormize::OrmError::msg(e.message))
                } else {
                    let row = e.row.map(|r| format!("row {r}: ")).unwrap_or_default();
                    Failure::caller(
                        ErrorType::Validation,
                        format!("temporalize: {row}{} ({})", e.message, e.code),
                    )
                }
            })?;
        Ok(self.present(call, rows))
    }

    async fn destroy(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        self.mutation_gate(call, MutationKind::Delete, "destroy")?;
        guards::scoped_mutation(req.where_.as_ref(), req.all)?;
        guards::filter_allowed(
            call.gates(),
            call.m,
            req.where_.as_ref(),
            self.options.regex_operators,
        )?;
        let where_ = req.where_.clone().unwrap_or_else(|| json!({}));
        let args = json!({ "delete": [where_.clone()] });
        let rows = self
            .writer(call, args)
            .mutate(
                call.name,
                &MutationArgs {
                    delete: vec![where_],
                    ..Default::default()
                },
            )
            .await
            .map_err(orm)?;
        Ok(self.present(call, rows))
    }

    fn method_name<'r>(&self, req: &'r Request) -> Result<&'r str, Failure> {
        req.method
            .as_deref()
            .filter(|m| !m.is_empty())
            .ok_or_else(|| {
                Failure::caller(ErrorType::Validation, "temporalize: 'method' is required")
            })
    }

    fn method_args(req: &Request) -> Map<String, Value> {
        match &req.args {
            Some(Value::Object(o)) => o.clone(),
            _ => Map::new(),
        }
    }

    async fn class_method(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        let method = self.method_name(req)?;
        if !self.options.expose_class_methods {
            return Err(unknown_method(call.name, method));
        }
        let f = call
            .m
            .methods
            .class
            .get(method)
            .ok_or_else(|| unknown_method(call.name, method))?;
        if !call.gates().mutation_class_method(call.name, method) {
            return Err(forbidden(format!(
                "temporalize: class method '{method}' not allowed for {}",
                call.name
            )));
        }
        f(MethodCall {
            model: call.name.to_string(),
            method: method.to_string(),
            args: Self::method_args(req),
            context: call.sc.context.clone(),
            row: None,
            conn: self.pool.clone(),
            registry: self.registry.clone(),
        })
        .await
        .map_err(orm)
    }

    /// A transform (declared under `expose.instanceMethods.mutations`) runs
    /// through the update path's `apply`, so what it writes is persisted and
    /// scoped; any other instance method loads the row and is called on it.
    async fn instance_method(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        let method = self.method_name(req)?;
        if !self.options.expose_instance_methods {
            return Err(unknown_method(call.name, method));
        }
        let id = self.require_id(call, req)?;
        let exposed = &call.m.definition.expose.instance_methods;
        let transform = exposed.mutations.contains_key(method)
            && call.m.methods.transforms.contains_key(method);
        if transform {
            if !call.gates().mutation_instance_method(call.name, method) {
                return Err(forbidden(format!(
                    "temporalize: instance method '{method}' not allowed for {}",
                    call.name
                )));
            }
            guards::writable(self.options.read_only)?;
            self.mutation_gate(call, MutationKind::Update, "update")?;
            let params = match &req.args {
                None | Some(Value::Null) | Some(Value::Bool(false)) => Value::Bool(true),
                Some(v) => v.clone(),
            };
            let mut apply = Map::new();
            apply.insert(method.to_string(), params);
            let entry = json!({
                "where": { &call.m.primary_key: { "eq": id } },
                "input": {},
                "limit": 1,
            });
            let args = json!({ "update": [entry.clone()], "apply": Value::Object(apply.clone()) });
            let rows = self
                .writer(call, args)
                .mutate(
                    call.name,
                    &MutationArgs {
                        apply: Some(apply),
                        update: vec![entry],
                        ..Default::default()
                    },
                )
                .await
                .map_err(orm)?;
            let row = rows.into_iter().next().ok_or_else(|| {
                Failure::caller(
                    ErrorType::NotFound,
                    format!("temporalize: {} '{id}' not found", call.name),
                )
            })?;
            return Ok(Value::Object(guards::project(call.gates(), call.m, row)));
        }
        let f = call
            .m
            .methods
            .instance
            .get(method)
            .ok_or_else(|| unknown_method(call.name, method))?;
        if !call.gates().query_instance_method(call.name, method) {
            return Err(forbidden(format!(
                "temporalize: instance method '{method}' not allowed for {}",
                call.name
            )));
        }
        let by_pk = Request {
            where_: Some(json!({ &call.m.primary_key: { "eq": id } })),
            ..Request::new(call.name, req.context.clone())
        };
        // the method sees the whole row, as a TS instance would
        let (rows, _) = self
            .read(&by_pk, call, Some(1), false, false, false)
            .await?;
        let row = rows.into_iter().next().ok_or_else(|| {
            Failure::caller(
                ErrorType::NotFound,
                format!("temporalize: {} '{id}' not found", call.name),
            )
        })?;
        f(MethodCall {
            model: call.name.to_string(),
            method: method.to_string(),
            args: Self::method_args(req),
            context: call.sc.context.clone(),
            row: Some(row),
            conn: self.pool.clone(),
            registry: self.registry.clone(),
        })
        .await
        .map_err(orm)
    }
}

fn unknown_method(model: &str, method: &str) -> Failure {
    Failure::caller(
        ErrorType::UnknownMethod,
        format!("temporalize: unknown method '{method}' on {model}"),
    )
}
