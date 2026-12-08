//! Running an operation (TS `createActivities`' bodies): the guards, the
//! caller's scope, then ormize's reader / writer. The Temporal activities in
//! [`crate::temporal`] are thin wrappers over [`Temporalize::run_on`].

use std::collections::BTreeMap;
use std::sync::Arc;

use ormize::adapter::{
    Backend, BoxFut, ColumnSpec, Connection, ExecResult, Pool, Stmt, Transaction,
};
use ormize::definition::ExposedMethod;
use ormize::model::{Event, MethodCall, Model};
use ormize::permission::{Gates, Permission, ScopeOperation};
use ormize::read::{ListQuery, Reader};
use ormize::scope::{merge_where, ScopeCx};
use ormize::write::{MutationArgs, RawKeys, Writer};
use ormize::{OrmError, Registry};
use sea_query::Value as SqlValue;
use serde_json::{json, Map, Value};

use crate::function::{valid_function_name, Function, FunctionCx};
use crate::guards;
use crate::names::{model_service_name, CsvUpload, ErrorType, Failure, FindAllResult, Op, Request};
use crate::params::coerce_transform_params;
use crate::queue::{
    build_queue_map, list_models, CommitFenceFn, Completion, FenceCall, Options, Origin, QueueMap,
    Validation,
};

/// gqlize's temporalize over an ormize registry and a connection.
pub struct Temporalize {
    registry: Arc<Registry>,
    pool: Pool,
    options: Options,
    names: Vec<String>,
    queue_map: QueueMap,
    functions: BTreeMap<String, Function>,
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

/// How close to its [`Origin::deadline`] a call may still commit. Later,
/// it rolls back with [`Failure::out_of_time`]: the time left is for the
/// commit and the result's way back to the server before the activity
/// times out there. The after-call hooks never eat into it: they get only
/// what is left before [`RETURN_MARGIN`] (see [`Temporalize::run_from`]).
pub const COMMIT_MARGIN: std::time::Duration = std::time::Duration::from_secs(3);

/// What a call with a deadline keeps for its result's way back to the
/// server: its after-call hooks may run until `deadline - RETURN_MARGIN`;
/// hooks still running then go on in the background, and the call returns
/// its outcome (a committed call is never answered as timed out because a
/// hook was slow).
pub const RETURN_MARGIN: std::time::Duration = std::time::Duration::from_secs(1);

/// How long the after-call hooks of a call due by `deadline` may hold its
/// answer back at `now`: what is left before [`RETURN_MARGIN`] (`None`: no
/// deadline, no bound).
pub fn hook_budget(
    deadline: Option<std::time::SystemTime>,
    now: std::time::SystemTime,
) -> Option<std::time::Duration> {
    deadline.map(|d| {
        d.duration_since(now)
            .unwrap_or_default()
            .saturating_sub(RETURN_MARGIN)
    })
}

/// Whether a call due by `deadline` may still commit now.
pub fn may_commit(deadline: Option<std::time::SystemTime>, now: std::time::SystemTime) -> bool {
    match deadline {
        Some(d) => now + COMMIT_MARGIN <= d,
        None => true,
    }
}

/// Commit `t` when the call succeeded, its commit fence (if any) passed
/// and its deadline allows it, else roll it back (a late call fails with
/// [`Failure::out_of_time`]).
async fn finish(
    t: Arc<dyn Transaction>,
    out: Result<Value, Failure>,
    deadline: Option<std::time::SystemTime>,
    fence: Option<(&CommitFenceFn, Op, &Request, &Origin)>,
) -> Result<Value, Failure> {
    let out = match (out, fence) {
        (Ok(v), Some((f, op, request, origin))) => f(FenceCall {
            op,
            request,
            origin,
            result: &v,
            connection: t.connection(),
        })
        .await
        .map(|()| v),
        (out, _) => out,
    };
    match out {
        Ok(_) if !may_commit(deadline, std::time::SystemTime::now()) => {
            t.rollback().await.ok();
            tracing::warn!(
                ?deadline,
                "temporalize: rolled back a call that finished too close to its deadline"
            );
            Err(Failure::out_of_time())
        }
        Ok(v) => {
            t.commit().await.map_err(orm)?;
            Ok(v)
        }
        Err(e) => {
            t.rollback().await.ok();
            Err(e)
        }
    }
}

/// Run the after-call hooks `run`, holding the call's answer back at most
/// `budget` (none: until they finish). Past it they go on in the
/// background (on the Tokio runtime the worker runs on) and the call
/// answers: a hook is never why a call that committed times out.
async fn run_hooks(
    run: impl std::future::Future<Output = ()> + Send + 'static,
    budget: Option<std::time::Duration>,
) {
    #[cfg(feature = "temporal")]
    if let (Some(budget), Ok(rt)) = (budget, tokio::runtime::Handle::try_current()) {
        let task = rt.spawn(run);
        if tokio::time::timeout(budget, task).await.is_err() {
            tracing::warn!(
                ?budget,
                "temporalize: after-call hooks overran the call's deadline; they go on in the background"
            );
        }
        return;
    }
    let _ = budget;
    run.await;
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
            functions: BTreeMap::new(),
        }
    }

    /// Register a named function (see [`crate::function`]). Refused: a name
    /// that is not `<service>.<verb>`, one already registered, or one whose
    /// service is a model's (its per-model activities own those names).
    pub fn function(mut self, function: Function) -> Result<Self, Failure> {
        let bad = |m: String| Failure::caller(ErrorType::Validation, m);
        let name = function.name.clone();
        if !valid_function_name(&name) {
            return Err(bad(format!(
                "temporalize: function name '{name}' is not <service>.<verb>"
            )));
        }
        if self.functions.contains_key(&name) {
            return Err(bad(format!(
                "temporalize: function '{name}' is registered twice"
            )));
        }
        let service = name.split_once('.').map(|(s, _)| s).unwrap_or_default();
        if let Some(model) = self.names.iter().find(|m| model_service_name(m) == service) {
            return Err(bad(format!(
                "temporalize: function '{name}' takes the service of model '{model}'"
            )));
        }
        let queue = function
            .queue
            .clone()
            .unwrap_or_else(|| self.options.default_function_queue());
        self.queue_map.add_function(&name, &queue);
        self.functions.insert(name, function);
        Ok(self)
    }

    /// The registered functions, by name.
    pub fn functions(&self) -> impl Iterator<Item = &Function> {
        self.functions.values()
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
    /// queue) the hosted-model (or hosted-function) check, then the
    /// operation, then the after-call hooks. [`Op::Function`] runs the
    /// function named in [`Request::method`].
    pub async fn run_from(&self, origin: Origin, op: Op, req: Request) -> Result<Value, Failure> {
        let (req, validated, out) = self.run_hooked(&origin, op, req).await;
        if !self.options.after.is_empty() {
            let deadline = origin.deadline;
            let completion = Arc::new(Completion {
                op,
                validated,
                mutating: self.call_mutating(op, &req),
                request: req,
                origin,
                outcome: out.clone(),
            });
            let hooks = self.options.after.clone();
            let run = async move {
                for hook in &hooks {
                    hook(completion.clone()).await;
                }
            };
            run_hooks(run, hook_budget(deadline, std::time::SystemTime::now())).await;
        }
        out
    }

    /// Whether a call writes: its operation, or the function it names.
    fn call_mutating(&self, op: Op, req: &Request) -> bool {
        match op {
            Op::Function => req
                .method
                .as_deref()
                .and_then(|n| self.functions.get(n))
                .is_some_and(|f| f.mutating),
            _ => op.mutating(),
        }
    }

    /// The request hooks, then the call; the request as the hooks left it
    /// (as it came, if one refused it) and whether every hook passed it.
    async fn run_hooked(
        &self,
        origin: &Origin,
        op: Op,
        req: Request,
    ) -> (Request, bool, Result<Value, Failure>) {
        let mut req = req;
        for hook in &self.options.validate {
            match hook(Validation {
                op,
                request: req.clone(),
                origin: origin.clone(),
            })
            .await
            {
                Ok(next) => req = next,
                Err(e) => return (req, false, Err(e)),
            }
        }
        let out = if op == Op::Function {
            self.run_function(origin, &req).await
        } else {
            self.run_model(origin, op, &req).await
        };
        (req, true, out)
    }

    async fn run_model(&self, origin: &Origin, op: Op, req: &Request) -> Result<Value, Failure> {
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
        self.run_unhooked(op, req, origin).await
    }

    /// A function call, after the request hooks: hosted on the queue, a
    /// context, authorized (else as unknown), writable if it writes; then
    /// its handler in the call's transaction.
    async fn run_function(&self, origin: &Origin, req: &Request) -> Result<Value, Failure> {
        let name = req.method.as_deref().unwrap_or_default();
        let unknown = || {
            Failure::caller(
                ErrorType::UnknownMethod,
                format!("temporalize: unknown or not permitted function '{name}'"),
            )
        };
        let function = self.functions.get(name).ok_or_else(unknown)?;
        if let Some(queue) = &origin.queue {
            if self.queue_map.queue_for_function(name) != Some(queue.as_str()) {
                return Err(unknown());
            }
        }
        guards::require_context(&req.context)?;
        if let Some(authorize) = &self.options.authorize_function {
            if !authorize(&req.context, name) {
                return Err(unknown());
            }
        }
        if function.mutating {
            guards::writable(self.options.read_only)?;
        }
        let permission = self
            .options
            .resolve_permission
            .as_ref()
            .and_then(|f| f(&req.context));
        let mut sc = self.scope_for(permission.clone(), &req.context);
        let txn = self.begin_txn(function.mutating, &req.context).await?;
        if let Some((t, rls)) = &txn {
            sc.txn = Some(t.clone());
            if *rls {
                sc.rls_identity = self.options.rls.as_ref().map(|c| c.identity(&req.context));
            }
        }
        let cx = FunctionCx {
            engine: self,
            name,
            mutating: function.mutating,
            request: req,
            origin,
            permission,
            sc,
        };
        let input = req.input.clone().unwrap_or(Value::Null);
        let out = function.handler.call(&cx, input).await;
        drop(cx);
        match txn {
            Some((t, _)) => {
                let fence = self.fence_for(function.mutating, Op::Function, req, origin);
                finish(t, out, origin.deadline, fence).await
            }
            None => out,
        }
    }

    /// The commit fence for a call that writes, when one is set.
    fn fence_for<'a>(
        &'a self,
        writes: bool,
        op: Op,
        req: &'a Request,
        origin: &'a Origin,
    ) -> Option<(&'a CommitFenceFn, Op, &'a Request, &'a Origin)> {
        self.options
            .commit_fence
            .as_ref()
            .filter(|_| writes)
            .map(|f| (f, op, req, origin))
    }

    /// A caller's scope for one call (no transaction yet).
    fn scope_for(&self, permission: Option<Arc<dyn Permission>>, context: &Value) -> ScopeCx {
        let mut sc = ScopeCx::new(permission, context.clone());
        sc.on_miss = self.options.on_scope_miss;
        // temporalize executes writes: a mutation plugin on the registry
        // (which may have handed this one off) must not take it again
        sc.direct = true;
        sc.filters = self
            .registry
            .models
            .values()
            .any(|m| !m.definition.options.filters.is_empty());
        sc
    }

    /// A model operation inside a call that is already open (a function's
    /// [`FunctionCx::run`]): the model, the caller's gates, then the
    /// operation on the call's scope and transaction.
    pub(crate) async fn run_in(
        &self,
        op: Op,
        req: &Request,
        permission: Option<Arc<dyn Permission>>,
        sc: ScopeCx,
    ) -> Result<Value, Failure> {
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
        if !Gates(permission.as_deref()).model(name) {
            return Err(unknown());
        }
        let call = Call {
            name,
            m,
            permission,
            sc,
        };
        self.dispatch(op, req, &call).await
    }

    /// Run `op` in-process (the request hooks run too).
    pub async fn run(&self, op: Op, req: &Request) -> Result<Value, Failure> {
        self.run_from(Origin::default(), op, req.clone()).await
    }

    async fn run_unhooked(&self, op: Op, req: &Request, origin: &Origin) -> Result<Value, Failure> {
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
        let mut sc = self.scope_for(permission.clone(), &req.context);
        let writes = op.mutating() || op == Op::InstanceMethod;
        let txn = self.begin_txn(writes, &req.context).await?;
        if let Some((t, rls)) = &txn {
            sc.txn = Some(t.clone());
            if *rls {
                sc.rls_identity = self.options.rls.as_ref().map(|c| c.identity(&req.context));
            }
        }
        let call = Call {
            name,
            m,
            permission,
            sc,
        };
        let out = self.dispatch(op, req, &call).await;
        drop(call);
        match txn {
            Some((t, _)) => {
                let fence = self.fence_for(writes, op, req, origin);
                finish(t, out, origin.deadline, fence).await
            }
            None => out,
        }
    }

    /// Whether calls run under Postgres row-level security: an
    /// [`Options::rls`] configuration on a Postgres pool. No model needs
    /// `options.rls.enabled` for it: the policies are the database's.
    pub fn rls_active(&self) -> bool {
        self.options.rls.is_some() && self.pool.backend() == Backend::Postgres
    }

    /// The call's transaction, and whether it carries an RLS identity: with
    /// RLS, every call runs in one transaction with the caller's role and
    /// settings; without, every write and method (TS `transactional`) runs
    /// in one plain transaction, so a failed call leaves nothing behind.
    async fn begin_txn(
        &self,
        writes: bool,
        context: &Value,
    ) -> Result<Option<(Arc<dyn Transaction>, bool)>, Failure> {
        if let (Some(config), true) = (&self.options.rls, self.rls_active()) {
            let t = config.begin(&*self.pool, context).await.map_err(orm)?;
            return Ok(Some((Arc::from(t), true)));
        }
        if writes {
            let t = self.pool.begin().await.map_err(orm)?;
            return Ok(Some((Arc::from(t), false)));
        }
        Ok(None)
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
            Op::Function => Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: a function is not a model operation",
            )),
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

    /// A method's connection: the call's transaction when there is one.
    fn method_conn(&self, call: &Call<'_>) -> Pool {
        match &call.sc.txn {
            Some(t) => Arc::new(TxnConn(t.clone())),
            None => self.pool.clone(),
        }
    }

    fn writer<'a>(&'a self, call: &'a Call<'_>, args: Value) -> Writer<'a> {
        Writer {
            registry: &self.registry,
            backend: self.pool.backend(),
            conn: self.db(call),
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

    fn input_object(input: Option<&Value>) -> Result<Map<String, Value>, Failure> {
        match input {
            Some(Value::Object(o)) => Ok(o.clone()),
            None | Some(Value::Null) => Ok(Map::new()),
            Some(_) => Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'input' must be an object",
            )),
        }
    }

    /// `select`'s input: relationship verbs only, on relationships the role
    /// may reach.
    fn select_input(&self, call: &Call<'_>, input: &Map<String, Value>) -> Result<(), Failure> {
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
        Ok(())
    }

    /// An `update` / `select` entry's guards, the gate aside: a filter (or
    /// `all`), permitted filter fields, a positive `limit`, and an input the
    /// role may write (`update`) or relationship verbs only (`select`).
    fn entry_guards(
        &self,
        call: &Call<'_>,
        op: Op,
        where_: Option<&Value>,
        all: bool,
        limit: Option<&Value>,
        input: Option<&Value>,
    ) -> Result<(Map<String, Value>, Option<u64>), Failure> {
        guards::scoped_mutation(where_, all)?;
        guards::filter_allowed(call.gates(), call.m, where_, self.options.regex_operators)?;
        let (limit, _) = guards::pagination(limit, None)?;
        let input = Self::input_object(input)?;
        if op == Op::Select {
            self.select_input(call, &input)?;
        } else {
            guards::input_allowed(call.gates(), call.m, &input, true)?;
        }
        Ok((input, limit))
    }

    /// The transform `method` declares (under
    /// `expose.instanceMethods.mutations`) when the model implements it.
    fn transform<'m>(&self, call: &Call<'m>, method: &str) -> Option<&'m ExposedMethod> {
        let decl = call
            .m
            .definition
            .expose
            .instance_methods
            .mutations
            .get(method)?;
        call.m
            .methods
            .transforms
            .contains_key(method)
            .then_some(decl)
    }

    /// One transform's gate and params (TS `coerceTransformParams`): the
    /// params to run it with.
    fn transform_params(
        &self,
        call: &Call<'_>,
        method: &str,
        params: Value,
    ) -> Result<Value, Failure> {
        let decl = self
            .transform(call, method)
            .ok_or_else(|| unknown_method(call.name, method))?;
        if !call.gates().mutation_instance_method(call.name, method) {
            return Err(forbidden(format!(
                "temporalize: instance method '{method}' not allowed for {}",
                call.name
            )));
        }
        coerce_transform_params(decl, params, method).map_err(|e| {
            Failure::caller(
                ErrorType::Validation,
                format!("temporalize: {}.{e}", call.name),
            )
        })
    }

    /// An `apply` bag: every transform gated and its params checked, as the
    /// `instanceMethod` operation does for one.
    fn check_apply(
        &self,
        call: &Call<'_>,
        apply: Option<&Map<String, Value>>,
    ) -> Result<Option<Map<String, Value>>, Failure> {
        let Some(apply) = apply else {
            return Ok(None);
        };
        let mut out = Map::new();
        for (method, params) in apply {
            out.insert(
                method.clone(),
                self.transform_params(call, method, params.clone())?,
            );
        }
        Ok(Some(out))
    }

    async fn create(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        self.mutation_gate(call, MutationKind::Create, "create")?;
        let input = Self::input_object(req.input.as_ref())?;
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
        let (input, limit) = self.entry_guards(
            call,
            op,
            req.where_.as_ref(),
            req.all,
            req.limit.as_ref(),
            req.input.as_ref(),
        )?;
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
    ///
    /// `all` opts one entry out of the filter requirement: an `update` /
    /// `select` entry carries its own `"all": true`; `Request::all` stands
    /// for it only in a mutation of one entry (and is refused otherwise, so
    /// it never reaches entries the caller did not mean).
    async fn mutate(&self, req: &Request, call: &Call<'_>) -> Result<Value, Failure> {
        use ormize::permission::MutationKind;
        let Some(m) = &req.mutation else {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'mutation' is required",
            ));
        };
        if !call.gates().mutation(call.name) {
            return Err(forbidden(format!(
                "temporalize: mutations not allowed for {}",
                call.name
            )));
        }
        let entries =
            m.create.len() + m.update.len() + m.delete.len() + m.restore.len() + m.select.len();
        if entries == 0 {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'mutation' has no entries",
            ));
        }
        if req.all && entries > 1 {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: 'all' applies to a mutation of one entry; put \"all\": true on each update / select entry instead",
            ));
        }
        let regex = self.options.regex_operators;
        let obj = |v: &Value, what: &str| -> Result<Map<String, Value>, Failure> {
            v.as_object().cloned().ok_or_else(|| {
                Failure::caller(
                    ErrorType::Validation,
                    format!("temporalize: a {what} entry must be an object"),
                )
            })
        };
        let mut checked = MutationArgs {
            create: m.create.clone(),
            delete: m.delete.clone(),
            restore: m.restore.clone(),
            ..Default::default()
        };
        for c in &m.create {
            self.mutation_gate(call, MutationKind::Create, "create")?;
            guards::input_allowed(call.gates(), call.m, &obj(c, "create")?, false)?;
        }
        for (op, list) in [(Op::Update, &m.update), (Op::Select, &m.select)] {
            for e in list {
                self.mutation_gate(call, MutationKind::Update, op.as_str())?;
                let mut e = obj(e, op.as_str())?;
                let all = match e.remove("all") {
                    None | Some(Value::Null) | Some(Value::Bool(false)) => req.all,
                    Some(Value::Bool(true)) => true,
                    Some(_) => {
                        return Err(Failure::caller(
                            ErrorType::Validation,
                            "temporalize: an entry's 'all' must be a boolean",
                        ))
                    }
                };
                self.entry_guards(
                    call,
                    op,
                    e.get("where"),
                    all,
                    e.get("limit"),
                    e.get("input"),
                )?;
                match op {
                    Op::Update => checked.update.push(Value::Object(e)),
                    _ => checked.select.push(Value::Object(e)),
                }
            }
        }
        for (kind, what, list) in [
            (MutationKind::Delete, "delete", &m.delete),
            (MutationKind::Restore, "restore", &m.restore),
        ] {
            for w in list {
                self.mutation_gate(call, kind, what)?;
                guards::scoped_mutation(Some(w), req.all)?;
                guards::filter_allowed(call.gates(), call.m, Some(w), regex)?;
            }
        }
        checked.apply = self.check_apply(call, m.apply.as_ref())?;
        let args = serde_json::to_value(&checked).unwrap_or_default();
        let rows = self
            .writer(call, args)
            .mutate(call.name, &checked)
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
        // gqlize's CSV gate: the model's `csv: false`, then `mutationCsv`
        if call.m.definition.csv == Some(Value::Bool(false))
            || !call.gates().mutation_csv(call.name)
        {
            return Err(forbidden(format!(
                "temporalize: CSV uploads not allowed for {}",
                call.name
            )));
        }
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
            if upload.op != CsvOperation::Create {
                // a row matches by its keys: an empty match is every row
                guards::scoped_mutation(row.where_.as_ref(), false)?;
            }
            if let Some(w) = &row.where_ {
                guards::filter_allowed(call.gates(), call.m, Some(w), regex)?;
            }
        }
        let apply = self.check_apply(call, upload.apply.as_ref())?;
        let checked = CsvUpload {
            apply: apply.clone(),
            ..upload.clone()
        };
        let args = serde_json::to_value(&checked).unwrap_or_default();
        let rows = self
            .writer(call, args)
            .write_csv(call.name, upload.op, &upload.rows, apply.as_ref())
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
            conn: self.method_conn(call),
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
        if self.transform(call, method).is_some() {
            // TS order: the method's gate, then read-only and the update
            // gate, then the params against the declared args
            if !call.gates().mutation_instance_method(call.name, method) {
                return Err(forbidden(format!(
                    "temporalize: instance method '{method}' not allowed for {}",
                    call.name
                )));
            }
            guards::writable(self.options.read_only)?;
            self.mutation_gate(call, MutationKind::Update, "update")?;
            // scheduling the activity is itself the ask
            let params = match &req.args {
                None | Some(Value::Null) | Some(Value::Bool(false)) => Value::Bool(true),
                Some(v) => v.clone(),
            };
            let params = self.transform_params(call, method, params)?;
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
            conn: self.method_conn(call),
            registry: self.registry.clone(),
        })
        .await
        .map_err(orm)
    }
}

/// The call's transaction as a [`Pool`], for [`MethodCall::conn`]: what a
/// method runs is part of the call (and, with RLS, runs as the caller).
struct TxnConn(Arc<dyn Transaction>);

impl Connection for TxnConn {
    fn backend(&self) -> Backend {
        self.0.backend()
    }
    fn query<'a>(
        &'a self,
        stmt: Stmt,
        columns: &'a [ColumnSpec],
    ) -> BoxFut<'a, Result<Vec<Vec<SqlValue>>, OrmError>> {
        self.0.query(stmt, columns)
    }
    fn execute<'a>(&'a self, stmt: Stmt) -> BoxFut<'a, Result<ExecResult, OrmError>> {
        self.0.execute(stmt)
    }
    fn begin<'a>(&'a self) -> BoxFut<'a, Result<Box<dyn Transaction>, OrmError>> {
        self.0.begin()
    }
    fn in_transaction(&self) -> bool {
        self.0.in_transaction()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self.0.as_any()
    }
    fn for_reads(&self) -> &dyn Connection {
        self.0.for_reads()
    }
    fn for_writes(&self) -> &dyn Connection {
        self.0.for_writes()
    }
}

fn unknown_method(model: &str, method: &str) -> Failure {
    Failure::caller(
        ErrorType::UnknownMethod,
        format!("temporalize: unknown method '{method}' on {model}"),
    )
}
