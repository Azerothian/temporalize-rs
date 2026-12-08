//! The Temporal half (feature `temporal`): per-model activities, generic
//! workflows, worker registration and a client.
//!
//! - **Activities** `<model-service>.<op>` ([`TemporalizeActivities`], e.g.
//!   `task.create`, `order-item.findAll`) are registered dynamically for each
//!   model hosted on the worker's queue. Each takes a [`Request`] (where
//!   `model` may be omitted and is inferred from the activity name) and
//!   returns JSON. A caller error is a non-retryable `ApplicationFailure`
//!   whose type is the [`ErrorType`] name; a database error is retryable.
//! - **Workflows** `<op>Workflow` (TS names: `createWorkflow`,
//!   `findAllWorkflow`, ..., plus `mutateWorkflow`, `csvWorkflow` and
//!   `functionWorkflow`) run the model's (or function's) activity, with the
//!   request's `activityOptions` (default: a 60 s start-to-close timeout),
//!   on the request's `activityQueue`, else on the workflow's own queue.
//!   With a workflow queue ([`crate::Options::workflow_queue`]) the client
//!   starts every workflow there and names the model's or function's queue
//!   in `activityQueue`: workflows and activities are polled apart.
//!   Write your own workflows for real orchestration, calling activities
//!   through [`ModelProxy`] or by name (`<model-service>.<op>`).
//! - [`register`] puts both on a worker for one queue;
//!   [`register_workflows`] only the workflows (a workflow queue's worker),
//!   [`register_activities`] only a queue's activities. A worker polls only
//!   the task types it has registrations for.
//! - [`TemporalizeClient`] runs an operation's workflow on the workflow
//!   queue, else on the model's (or function's) queue.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::Value;
use temporalio_client::errors::WorkflowGetResultError;
use temporalio_client::{
    Client, WorkflowGetResultOptions, WorkflowStartOptions, WorkflowTerminateOptions,
};
use temporalio_common::error::{ApplicationFailure, IncomingError};
use temporalio_common::protos::temporal::api::common::v1::Payload;
use temporalio_common::{ActivityCloseTimeouts, ActivityDefinition, RetryPolicy};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::activities::{
    ActivityContext, ActivityDefinitions, ActivityError, ActivityImplementer, ExecutableActivity,
};
use temporalio_sdk::{
    ActivityExecutionError, ActivityOptions, WorkerOptions, WorkflowContext, WorkflowContextView,
    WorkflowResult,
};

use crate::engine::Temporalize;
use crate::names::{ActivityConfig, ErrorType, Failure, Op, Request, WireDuration};
use crate::queue::{Origin, QueueMap};

/// How long one activity may run by default (TS `DEFAULT_ACTIVITY_OPTIONS`).
pub const ACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

/// A [`Failure`] as Temporal carries it: a caller error is a non-retryable
/// `ApplicationFailure` whose type is the [`ErrorType`] name; anything else
/// is untyped and retryable.
fn application_failure(f: &Failure) -> ApplicationFailure {
    let source = anyhow::anyhow!(f.message.clone());
    match f.kind {
        Some(k) => ApplicationFailure::builder(source)
            .type_name(k.as_str().to_owned())
            .non_retryable(true)
            .build(),
        None => ApplicationFailure::builder(source).build(),
    }
}

fn to_activity_error(f: Failure) -> ActivityError {
    ActivityError::from(application_failure(&f))
}

/// The activity options a generic workflow runs its activity with (TS
/// `activityOptions`): [`ACTIVITY_TIMEOUT`] start-to-close unless the
/// request sets a close timeout.
pub fn activity_options(config: Option<&ActivityConfig>) -> Result<ActivityOptions, Failure> {
    let Some(c) = config else {
        return Ok(ActivityOptions::start_to_close_timeout(ACTIVITY_TIMEOUT));
    };
    c.check()?;
    // `check` passed: every duration parses
    let d = |v: &Option<WireDuration>| v.as_ref().and_then(|v| v.to_duration().ok());
    let close = match (
        d(&c.start_to_close_timeout),
        d(&c.schedule_to_close_timeout),
    ) {
        (Some(start_to_close), Some(schedule_to_close)) => {
            ActivityCloseTimeouts::ScheduleAndStartToClose {
                schedule_to_close,
                start_to_close,
            }
        }
        (None, Some(s)) => ActivityCloseTimeouts::ScheduleToClose(s),
        (Some(s), None) => ActivityCloseTimeouts::StartToClose(s),
        (None, None) => ActivityCloseTimeouts::StartToClose(ACTIVITY_TIMEOUT),
    };
    let mut o = ActivityOptions::with_close_timeouts(close).build();
    o.schedule_to_start_timeout = d(&c.schedule_to_start_timeout);
    o.heartbeat_timeout = d(&c.heartbeat_timeout);
    if let Some(r) = &c.retry {
        let mut p = RetryPolicy::default();
        if let Some(i) = d(&r.initial_interval) {
            p.set_initial_interval(i);
        }
        if let Some(b) = r.backoff_coefficient {
            p.set_backoff_coefficient(b);
        }
        p.set_maximum_interval(d(&r.maximum_interval));
        p.set_maximum_attempts(r.maximum_attempts.unwrap_or(0));
        p.set_non_retryable_error_types(r.non_retryable_error_types.clone());
        o.retry_policy = Some(p);
    }
    Ok(o)
}

/// Dynamic activity definition for one per-model operation
/// (`<model-service>.<op>`): `Request` in, JSON `Value` out.
///
/// Used both for worker registration (via [`TemporalizeActivities`]) and for
/// invoking per-model activities from workflow code ([`ModelProxy`] and the
/// generic workflows).
#[derive(Debug, Clone)]
pub struct ModelActivity(String);

impl ModelActivity {
    /// Activity definition for `op` on `model` (`op.activity(model)`).
    pub fn new(model: &str, op: Op) -> Self {
        ModelActivity(op.activity(model))
    }

    /// Activity definition for the function `name` (workflow code calling a
    /// [`crate::Function`] by its activity).
    pub fn function(name: impl Into<String>) -> Self {
        ModelActivity(name.into())
    }
}

impl ActivityDefinition for ModelActivity {
    type Input = Request;
    type Output = Value;

    fn name(&self) -> &str {
        &self.0
    }
}

thread_local! {
    /// Holds the activity name being inserted into `ActivityDefinitions` during
    /// `TemporalizeActivities::register_all`. `register_activity` reads
    /// `ModelActivity::definition().name()` synchronously on the same thread.
    static REGISTERING_NAME: RefCell<Option<String>> = const { RefCell::new(None) };
}

impl ExecutableActivity for ModelActivity {
    type Implementer = TemporalizeActivities;
    const REQUIRES_INSTANCE: bool = true;

    fn definition() -> Self {
        let name = REGISTERING_NAME
            .with(|cell| cell.borrow_mut().take())
            .unwrap_or_else(|| "<temporalize-dynamic>".to_owned());
        ModelActivity(name)
    }

    fn execute(
        receiver: Option<Arc<Self::Implementer>>,
        ctx: ActivityContext,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, ActivityError>> {
        let Some(this) = receiver else {
            return Box::pin(async {
                Err(to_activity_error(Failure::transient(
                    "temporalize: missing TemporalizeActivities instance",
                )))
            });
        };
        Box::pin(async move { this.dispatch(ctx, input).await })
    }
}

fn decode_headers(headers: &HashMap<String, Payload>) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    for (k, payload) in headers {
        if let Ok(value) = serde_json::from_slice::<Value>(&payload.data) {
            out.insert(k.clone(), value);
        }
    }
    out
}

/// What an activity name runs.
#[derive(Debug, Clone)]
enum Bound {
    /// `<model-service>.<op>`: the model's operation
    Model(String, Op),
    /// a named function
    Function(String),
}

/// The activities hosted on one task queue: `<model-service>.<op>` for every
/// model assigned to `queue` in the engine's [`QueueMap`], and every function
/// on it; models and functions the queue does not host are refused.
pub struct TemporalizeActivities {
    engine: Arc<Temporalize>,
    queue: String,
    /// `activity_name` → what it runs
    dispatch: BTreeMap<String, Bound>,
}

impl TemporalizeActivities {
    pub fn new(engine: Arc<Temporalize>, queue: impl Into<String>) -> Self {
        let queue = queue.into();
        let mut dispatch = BTreeMap::new();
        for model in engine.queue_map().models_on(&queue) {
            for op in Op::ALL {
                dispatch.insert(op.activity(model), Bound::Model(model.clone(), op));
            }
        }
        for function in engine.queue_map().functions_on(&queue) {
            dispatch.insert(function.clone(), Bound::Function(function.clone()));
        }
        TemporalizeActivities {
            engine,
            queue,
            dispatch,
        }
    }

    /// The activity names registered on this worker's queue (per-model and
    /// functions), sorted.
    pub fn activity_names(&self) -> Vec<String> {
        self.dispatch.keys().cloned().collect()
    }

    async fn dispatch(
        &self,
        ctx: ActivityContext,
        mut req: Request,
    ) -> Result<Value, ActivityError> {
        let info = ctx.info();
        let Some(bound) = self.dispatch.get(&info.activity_type) else {
            return Err(to_activity_error(Failure::caller(
                ErrorType::UnknownModel,
                format!(
                    "temporalize: activity '{}' is not hosted on queue '{}'",
                    info.activity_type, self.queue
                ),
            )));
        };

        let op = match bound {
            Bound::Model(bound_model, op) => {
                if req.model.is_empty() {
                    req.model = bound_model.clone();
                } else if self.engine.resolve(&req.model) != Some(bound_model.as_str()) {
                    return Err(to_activity_error(Failure::caller(
                        ErrorType::UnknownModel,
                        format!(
                            "temporalize: unknown or not permitted model '{}'",
                            req.model
                        ),
                    )));
                }
                *op
            }
            Bound::Function(name) => {
                // the activity names the function; a request naming another
                // is refused, not run as that one
                match req.method.as_deref() {
                    None => req.method = Some(name.clone()),
                    Some(m) if m == name => {}
                    Some(m) => {
                        return Err(to_activity_error(Failure::caller(
                            ErrorType::UnknownMethod,
                            format!("temporalize: unknown or not permitted function '{m}'"),
                        )));
                    }
                }
                Op::Function
            }
        };

        let origin = Origin {
            queue: Some(self.queue.clone()),
            namespace: Some(info.namespace.clone()),
            workflow_id: info.workflow_id.clone(),
            workflow_run_id: info.workflow_run_id.clone(),
            workflow_type: info.workflow_type.clone(),
            activity_type: Some(info.activity_type.clone()),
            headers: decode_headers(ctx.headers()),
            deadline: info.deadline,
        };

        self.engine
            .run_from(origin, op, req)
            .await
            .map_err(to_activity_error)
    }
}

impl ActivityImplementer for TemporalizeActivities {
    fn register_all(self: Arc<Self>, defs: &mut ActivityDefinitions) {
        for name in self.dispatch.keys() {
            REGISTERING_NAME.with(|cell| {
                *cell.borrow_mut() = Some(name.clone());
            });
            defs.register_activity::<ModelActivity>(Arc::clone(&self));
        }
    }
}

/// The options and request a generic workflow runs its activity with: the
/// request's `activityOptions`, on its `activityQueue` (taken out of the
/// request the activity gets), else on the workflow's own queue.
fn routed(mut req: Request) -> Result<(ActivityOptions, Request), Failure> {
    let mut options = activity_options(req.activity_options.as_ref())?;
    if let Some(queue) = req.activity_queue.take().filter(|q| !q.is_empty()) {
        options.task_queue = Some(queue);
    }
    Ok((options, req))
}

/// What a generic workflow keeps of its execution timeout for itself: the
/// time to record its activity's result and complete before it times out.
pub const WORKFLOW_MARGIN: Duration = Duration::from_secs(2);

/// The least time an activity is scheduled with when the workflow has an
/// execution timeout; with less left, the workflow fails at once with
/// [`Failure::out_of_time`].
pub const MIN_ACTIVITY_TIME: Duration = Duration::from_secs(1);

/// What is left of a workflow's execution timeout (`timeout` from `start`)
/// at `now`, less [`WORKFLOW_MARGIN`]; `None` without a timeout.
pub fn time_left(
    start: Option<std::time::SystemTime>,
    timeout: Option<Duration>,
    now: Option<std::time::SystemTime>,
) -> Option<Duration> {
    let (start, timeout) = (start?, timeout?);
    let now = now.unwrap_or(start);
    let left = (start + timeout).duration_since(now).unwrap_or_default();
    Some(left.saturating_sub(WORKFLOW_MARGIN))
}

/// `options` bounded by `left`: the activity must be picked up
/// (schedule-to-start) and finish (schedule-to-close, start-to-close)
/// within it, so it can never run after the workflow has timed out (and
/// with [`Origin::deadline`] it never commits after its own timeout).
pub fn bounded(mut options: ActivityOptions, left: Duration) -> ActivityOptions {
    let cap = |d: Duration| d.min(left);
    options.close_timeouts = match options.close_timeouts {
        ActivityCloseTimeouts::ScheduleToClose(s) => ActivityCloseTimeouts::ScheduleToClose(cap(s)),
        ActivityCloseTimeouts::StartToClose(s) => ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close: left,
            start_to_close: cap(s),
        },
        ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close,
            start_to_close,
        } => ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close: cap(schedule_to_close),
            start_to_close: cap(start_to_close),
        },
        // a kind added later: bounded as a whole
        _ => ActivityCloseTimeouts::ScheduleToClose(left),
    };
    options.schedule_to_start_timeout = Some(options.schedule_to_start_timeout.map_or(left, cap));
    options
}

/// [`routed`], bounded by what is left of the workflow's execution timeout
/// (when it has one; [`TemporalizeClient::call_timeout`] sets it).
fn routed_in<W>(
    ctx: &WorkflowContext<W>,
    req: Request,
) -> Result<(ActivityOptions, Request), Failure> {
    let (options, req) = routed(req)?;
    let info = ctx.info();
    match time_left(
        info.start_time(),
        info.execution_timeout(),
        ctx.workflow_time(),
    ) {
        None => Ok((options, req)),
        Some(left) if left < MIN_ACTIVITY_TIME => Err(Failure::out_of_time()),
        Some(left) => Ok((bounded(options, left), req)),
    }
}

/// One generic workflow per operation: run the model's activity (on the
/// request's `activityQueue`, else the workflow's own queue), return its
/// result.
macro_rules! generic_workflow {
    ($ty:ident, $name:literal, $op:expr) => {
        #[doc = concat!("`", $name, "`: runs the model's `", stringify!($op), "` activity once.")]
        #[workflow]
        pub struct $ty {
            req: Request,
        }

        #[workflow_methods]
        impl $ty {
            #[init]
            fn new(_ctx: &WorkflowContextView, req: Request) -> Self {
                Self { req }
            }

            #[run(name = $name)]
            pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
                let req = ctx.state(|s| s.req.clone());
                if req.model.is_empty() {
                    return Err(application_failure(&Failure::caller(
                        ErrorType::UnknownModel,
                        "temporalize: request is missing model",
                    ))
                    .into());
                }
                let (options, req) = routed_in(ctx, req).map_err(|f| application_failure(&f))?;
                let activity = ModelActivity::new(&req.model, $op);
                let out = ctx.execute_activity(activity, req, options).await?;
                Ok(out)
            }
        }
    };
}

generic_workflow!(CreateWorkflow, "createWorkflow", Op::Create);
generic_workflow!(FindAllWorkflow, "findAllWorkflow", Op::FindAll);
generic_workflow!(FindOneWorkflow, "findOneWorkflow", Op::FindOne);
generic_workflow!(FindByPkWorkflow, "findByPkWorkflow", Op::FindByPk);
generic_workflow!(CountWorkflow, "countWorkflow", Op::Count);
generic_workflow!(UpdateWorkflow, "updateWorkflow", Op::Update);
generic_workflow!(DestroyWorkflow, "destroyWorkflow", Op::Destroy);
generic_workflow!(SelectWorkflow, "selectWorkflow", Op::Select);
generic_workflow!(ClassMethodWorkflow, "classMethodWorkflow", Op::ClassMethod);
generic_workflow!(MutateWorkflow, "mutateWorkflow", Op::Mutate);
generic_workflow!(CsvWorkflow, "csvWorkflow", Op::Csv);

/// `functionWorkflow`: runs the function named in [`Request::method`] once
/// (its activity, on the request's `activityQueue`, else the workflow's own
/// queue).
#[workflow]
pub struct FunctionWorkflow {
    req: Request,
}

#[workflow_methods]
impl FunctionWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, req: Request) -> Self {
        Self { req }
    }

    #[run(name = "functionWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
        let req = ctx.state(|s| s.req.clone());
        let Some(name) = req.method.clone().filter(|m| !m.is_empty()) else {
            return Err(application_failure(&Failure::caller(
                ErrorType::UnknownMethod,
                "temporalize: request is missing the function's name (method)",
            ))
            .into());
        };
        let (options, req) = routed_in(ctx, req).map_err(|f| application_failure(&f))?;
        let out = ctx
            .execute_activity(ModelActivity(name), req, options)
            .await?;
        Ok(out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_workflow_is_told_from_its_outcome() {
        use temporalio_client::tonic::Status;
        // the workflow's outcome: not lost
        let timed_out = get_result_error(WorkflowGetResultError::TimedOut);
        assert!(!timed_out.lost() && timed_out.kind == Some(ErrorType::Unavailable));
        assert!(!get_result_error(WorkflowGetResultError::ContinuedAsNew).lost());
        // lost track of it: a transport or server error while waiting, a
        // workflow the server no longer finds
        for e in [
            WorkflowGetResultError::Rpc(Status::unavailable("transport error")),
            WorkflowGetResultError::NotFound(Status::not_found("gone")),
        ] {
            let e = get_result_error(e);
            assert!(e.lost() && e.kind.is_none() && !e.refused(), "{e:?}");
        }
        // a start error: whether it started is not known
        let start = start_error(std::io::Error::other("connection reset"));
        assert!(start.lost() && start.kind.is_none(), "{start:?}");
        assert_eq!(start.message, "connection reset");
        // built by hand: never lost
        assert!(!ClientError::new(None, "x").lost());
        assert!(!ClientError::out_of_time().lost());
        assert!(ClientError::lost_track("x").lost());
    }

    #[test]
    fn a_bounded_workflow_bounds_its_activity_by_the_time_left() {
        use std::time::UNIX_EPOCH;
        let t0 = UNIX_EPOCH + Duration::from_secs(1_000);
        let s = Duration::from_secs;
        // no execution timeout: unbounded
        assert_eq!(time_left(Some(t0), None, Some(t0)), None);
        // 30 s, 10 s in: 20 s left, less the workflow's margin
        assert_eq!(
            time_left(Some(t0), Some(s(30)), Some(t0 + s(10))),
            Some(s(20) - WORKFLOW_MARGIN)
        );
        // past it: nothing left
        assert_eq!(
            time_left(Some(t0), Some(s(30)), Some(t0 + s(40))),
            Some(Duration::ZERO)
        );
        let o = bounded(activity_options(None).unwrap(), s(20));
        assert_eq!(
            o.close_timeouts,
            ActivityCloseTimeouts::ScheduleAndStartToClose {
                schedule_to_close: s(20),
                start_to_close: s(20),
            }
        );
        assert_eq!(o.schedule_to_start_timeout, Some(s(20)));
        // shorter timeouts are kept
        let mut short = ActivityOptions::start_to_close_timeout(s(5));
        short.schedule_to_start_timeout = Some(s(3));
        let o = bounded(short, s(20));
        assert_eq!(
            o.close_timeouts,
            ActivityCloseTimeouts::ScheduleAndStartToClose {
                schedule_to_close: s(20),
                start_to_close: s(5),
            }
        );
        assert_eq!(o.schedule_to_start_timeout, Some(s(3)));
    }

    #[test]
    fn a_call_commits_only_well_before_its_deadline() {
        use crate::engine::{may_commit, COMMIT_MARGIN};
        let now = std::time::SystemTime::now();
        assert!(may_commit(None, now));
        assert!(may_commit(Some(now + COMMIT_MARGIN), now));
        assert!(!may_commit(Some(now + COMMIT_MARGIN / 2), now));
        assert!(!may_commit(Some(now), now));
        assert!(Failure::out_of_time().kind == Some(ErrorType::Unavailable));
        assert!(!Failure::out_of_time().refused());
        assert!(Failure::caller(ErrorType::Forbidden, "no").refused());
        assert_eq!(
            ErrorType::from_name("TemporalizeUnavailable"),
            Some(ErrorType::Unavailable)
        );
    }

    #[test]
    fn a_workflow_routes_its_activity_to_the_requests_queue() {
        let req = Request::new("Note", serde_json::json!({}));
        let (o, out) = routed(req.clone()).unwrap();
        assert_eq!(o.task_queue, None);
        assert_eq!(out, req);
        let (o, out) = routed(req.clone().activity_queue("app.Note")).unwrap();
        assert_eq!(o.task_queue.as_deref(), Some("app.Note"));
        // the activity's request no longer names it
        assert_eq!(out, req);
        let (o, _) = routed(req.activity_queue("")).unwrap();
        assert_eq!(o.task_queue, None);
    }
}

generic_workflow!(
    InstanceMethodWorkflow,
    "instanceMethodWorkflow",
    Op::InstanceMethod
);

/// A model's operations from workflow code (TS `createModelProxy`), with the
/// caller's context attached to every call. The context travels in the
/// activity's request, so it reaches the request hooks
/// ([`crate::Options::validate`]) and the permission gate on the worker.
///
/// Each operation schedules the model's own activity (`<model-service>.<op>`,
/// e.g. `item.create`, `grant.create`) on the model's queue.
///
/// ```ignore
/// #[run]
/// pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
///     let (input, caller) = ctx.state(|s| (s.input.clone(), s.context.clone()));
///     let items = ModelProxy::new("Item", caller.clone()).on_queue("parton.postgres.Item");
///     let created = items.create(ctx, json!({"name": input.name})).await?;
///     let grants = ModelProxy::new("Grant", caller).on_queue("parton.postgres.Grant");
///     grants.create(ctx, json!({"itemId": created[0]["id"]})).await?;
///     Ok(created)
/// }
/// ```
#[derive(Debug, Clone)]
pub struct ModelProxy {
    model: String,
    context: Value,
    options: ActivityOptions,
}

// `ActivityExecutionError` is the SDK's own (large) error, returned as is so
// `?` converts it into a `WorkflowResult`; the SDK allows the lint too
#[allow(clippy::result_large_err)]
impl ModelProxy {
    /// `model`'s operations for the caller `context`, on the workflow's own
    /// task queue (see [`Self::on_queue`]) with a [`ACTIVITY_TIMEOUT`].
    pub fn new(model: impl Into<String>, context: Value) -> Self {
        ModelProxy {
            model: model.into(),
            context,
            options: ActivityOptions::start_to_close_timeout(ACTIVITY_TIMEOUT),
        }
    }

    /// From a [`QueueMap`]: on the model's queue. `None` for a model the
    /// map does not know.
    pub fn from_queue_map(map: &QueueMap, model: &str, context: Value) -> Option<Self> {
        let queue = map.queue_for(model)?.to_string();
        Some(Self::new(model, context).on_queue(queue))
    }

    /// Schedule the activities on `queue` (the model's queue, when the
    /// workflow runs elsewhere).
    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.options.task_queue = Some(queue.into());
        self
    }

    /// Replace the activity options (timeouts, retry policy). The queue set
    /// by [`Self::on_queue`] is kept unless `options` names one.
    pub fn options(mut self, mut options: ActivityOptions) -> Self {
        if options.task_queue.is_none() {
            options.task_queue = self.options.task_queue.take();
        }
        self.options = options;
        self
    }

    /// A request for this model and context, to fill in.
    pub fn request(&self) -> Request {
        Request::new(self.model.clone(), self.context.clone())
    }

    /// Run `op`. The request's model and context are this proxy's,
    /// whatever `req` carried.
    pub async fn run<W>(
        &self,
        ctx: &WorkflowContext<W>,
        op: Op,
        req: Request,
    ) -> Result<Value, ActivityExecutionError> {
        let req = Request {
            model: self.model.clone(),
            context: self.context.clone(),
            ..req
        };
        let activity = ModelActivity::new(&self.model, op);
        ctx.execute_activity(activity, req, self.options.clone())
            .await
    }

    pub async fn create<W>(
        &self,
        ctx: &WorkflowContext<W>,
        input: Value,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::Create, self.request().input(input)).await
    }

    pub async fn find_all<W>(
        &self,
        ctx: &WorkflowContext<W>,
        req: Request,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::FindAll, req).await
    }

    pub async fn find_by_pk<W>(
        &self,
        ctx: &WorkflowContext<W>,
        id: Value,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::FindByPk, self.request().id(id)).await
    }

    pub async fn update<W>(
        &self,
        ctx: &WorkflowContext<W>,
        where_: Value,
        input: Value,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::Update, self.request().where_(where_).input(input))
            .await
    }

    pub async fn destroy<W>(
        &self,
        ctx: &WorkflowContext<W>,
        where_: Value,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::Destroy, self.request().where_(where_))
            .await
    }

    pub async fn class_method<W>(
        &self,
        ctx: &WorkflowContext<W>,
        method: &str,
        args: Option<Value>,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(ctx, Op::ClassMethod, self.request().method(method, args))
            .await
    }

    pub async fn instance_method<W>(
        &self,
        ctx: &WorkflowContext<W>,
        id: Value,
        method: &str,
        args: Option<Value>,
    ) -> Result<Value, ActivityExecutionError> {
        self.run(
            ctx,
            Op::InstanceMethod,
            self.request().id(id).method(method, args),
        )
        .await
    }
}

/// Register the activities hosted on `queue` (per-model and functions) and,
/// unless `activities_only`, the generic workflows, on a worker polling
/// `queue`.
pub fn register(
    opts: &mut WorkerOptions,
    engine: Arc<Temporalize>,
    queue: &str,
    activities_only: bool,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    register_activities(opts, engine, queue);
    if !activities_only {
        register_workflows(opts)?;
    }
    Ok(())
}

/// Register the activities hosted on `queue` (its models' per-model
/// activities and its functions) on a worker polling `queue`; returns how
/// many. With none, nothing is registered (a worker with no activities does
/// not poll for activity tasks).
pub fn register_activities(
    opts: &mut WorkerOptions,
    engine: Arc<Temporalize>,
    queue: &str,
) -> usize {
    let activities = TemporalizeActivities::new(engine, queue);
    let n = activities.dispatch.len();
    if n > 0 {
        opts.register_activities(activities);
    }
    n
}

/// Register the generic workflows (and `functionWorkflow`) alone: for the
/// worker of a workflow queue ([`crate::Options::workflow_queue`]), which
/// polls workflow tasks only, while each activity runs on its model's or
/// function's queue.
pub fn register_workflows(
    opts: &mut WorkerOptions,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    opts.register_workflow::<CreateWorkflow>()?;
    opts.register_workflow::<FindAllWorkflow>()?;
    opts.register_workflow::<FindOneWorkflow>()?;
    opts.register_workflow::<FindByPkWorkflow>()?;
    opts.register_workflow::<CountWorkflow>()?;
    opts.register_workflow::<UpdateWorkflow>()?;
    opts.register_workflow::<DestroyWorkflow>()?;
    opts.register_workflow::<SelectWorkflow>()?;
    opts.register_workflow::<ClassMethodWorkflow>()?;
    opts.register_workflow::<InstanceMethodWorkflow>()?;
    opts.register_workflow::<MutateWorkflow>()?;
    opts.register_workflow::<CsvWorkflow>()?;
    opts.register_workflow::<FunctionWorkflow>()?;
    Ok(())
}

/// Runs operations as workflows: on the workflow queue (the map's
/// [`QueueMap::workflow_queue`], or [`TemporalizeClient::workflow_queue`]),
/// with each activity on its model's or function's queue; without one, on
/// the model's (or function's) queue itself. Built from a [`QueueMap`], so a
/// client process needs no registry and no database.
#[derive(Clone)]
pub struct TemporalizeClient {
    client: Client,
    queue_map: QueueMap,
    id_prefix: String,
    workflow_queue: Option<String>,
    call_timeout: Option<Duration>,
}

/// A failed client call. `kind` is set when the activity (or a request
/// hook, or the generic workflow) failed with a caller error: read from the
/// `ApplicationFailure`'s type, never from its text. [`ClientError::lost`]
/// tells a call whose workflow the client lost track of (its outcome is
/// not known) from one that failed.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientError {
    pub kind: Option<ErrorType>,
    pub message: String,
    /// See [`ClientError::lost`].
    lost: bool,
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ClientError {}

impl ClientError {
    /// A workflow failure: the failure chain (workflow → activity →
    /// application failure) is walked to its end; `kind` is the innermost
    /// application failure typed with an [`ErrorType`] name, `message` the
    /// innermost failure's message.
    pub fn from_failure(e: &IncomingError) -> Self {
        let mut kind = None;
        let mut timed_out = false;
        let mut message = e.failure().message.clone();
        let mut next = Some(e);
        while let Some(f) = next {
            match f {
                IncomingError::Application(a) => {
                    if let Some(k) = a.type_name().and_then(ErrorType::from_name) {
                        kind = Some(k);
                    }
                }
                IncomingError::Timeout(_) => timed_out = true,
                _ => {}
            }
            message = f.failure().message.clone();
            next = f.cause();
        }
        if kind.is_none() && timed_out {
            // an activity no worker picked up (schedule-to-start) or that
            // ran past its timeout: its commit was refused at the deadline
            return ClientError::out_of_time();
        }
        ClientError::new(kind, message)
    }

    /// An error of `kind` with `message`: the workflow's (or the client's)
    /// answer, not a lost workflow ([`ClientError::lost`] is false).
    pub fn new(kind: Option<ErrorType>, message: impl Into<String>) -> Self {
        ClientError {
            kind,
            message: message.into(),
            lost: false,
        }
    }

    /// An error for a workflow the client lost track of ([`ClientError::lost`]),
    /// with `message` (the transport's or the server's error).
    pub fn lost_track(message: impl Into<String>) -> Self {
        ClientError {
            kind: None,
            message: message.into(),
            lost: true,
        }
    }

    /// The call ran out of time ([`ErrorType::Unavailable`],
    /// [`crate::OUT_OF_TIME`]).
    pub fn out_of_time() -> Self {
        ClientError::new(Some(ErrorType::Unavailable), crate::OUT_OF_TIME)
    }

    /// Whether the caller was refused (not trusted, not permitted, unknown,
    /// invalid), as opposed to the call failing or running out of time.
    pub fn refused(&self) -> bool {
        matches!(self.kind, Some(k) if k != ErrorType::Unavailable)
    }

    /// Whether the client lost track of the workflow rather than hearing
    /// its outcome: starting it failed (the server may still have started
    /// it: a reply lost on the way is a start error too), or waiting for
    /// its result failed with something that is not the workflow's own
    /// outcome (a transport or server error, `NotFound`, a result that
    /// could not be decoded). `kind` is then `None`, and the workflow may
    /// have run, may still run until its execution timeout, or never ran:
    /// the error says nothing about what it did. A host that must answer
    /// truthfully asks its own record (a commit fence, see
    /// [`crate::queue::FenceCall`]). False for a workflow's failure, its
    /// timeout ([`ClientError::out_of_time`]), its cancellation or
    /// termination, and for errors raised before contacting the server.
    pub fn lost(&self) -> bool {
        self.lost
    }
}

fn get_result_error(e: WorkflowGetResultError) -> ClientError {
    match &e {
        WorkflowGetResultError::Failed(f) => ClientError::from_failure(f),
        // the execution timeout: no worker ran it in time; the server has
        // closed it, so it never runs later
        WorkflowGetResultError::TimedOut => ClientError::out_of_time(),
        // the workflow's own end (cancelled, terminated, continued as new)
        _ if e.is_workflow_outcome() => ClientError::new(None, e.to_string()),
        // not its outcome: the client lost track of it
        _ => ClientError::lost_track(e.to_string()),
    }
}

/// Starting a workflow failed: whether the server started it is not known
/// (its reply may be what was lost), so the workflow is lost
/// ([`ClientError::lost`]), never reported as anything else.
fn start_error(e: impl std::error::Error) -> ClientError {
    ClientError::lost_track(e.to_string())
}

impl TemporalizeClient {
    pub fn new(client: Client, queue_map: QueueMap) -> Self {
        TemporalizeClient {
            client,
            workflow_queue: queue_map.workflow_queue.clone(),
            queue_map,
            id_prefix: "temporalize-".into(),
            call_timeout: None,
        }
    }

    /// Bound every call to `timeout` (none by default): the workflow's
    /// execution timeout, and its activity is scheduled to start and to
    /// close within what is left of it (less [`WORKFLOW_MARGIN`]). A call
    /// no worker finishes in time fails with [`ClientError::out_of_time`]
    /// ([`ErrorType::Unavailable`]) and never runs afterwards: the server
    /// closes the workflow (an activity task it still holds is dropped),
    /// and an activity that would commit past its own timeout rolls back
    /// ([`crate::Origin::deadline`]).
    pub fn call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = Some(timeout);
        self
    }

    /// Start every workflow on `queue` (its workers register
    /// [`register_workflows`]); each workflow runs its activity on the
    /// model's or function's queue. Overrides the map's workflow queue.
    pub fn workflow_queue(mut self, queue: impl Into<String>) -> Self {
        self.workflow_queue = Some(queue.into());
        self
    }

    /// The queue workflows start on (`None`: each on its activity's queue).
    pub fn workflow_queue_name(&self) -> Option<&str> {
        self.workflow_queue.as_deref()
    }

    /// Prepended to generated workflow ids (default `temporalize-`).
    pub fn workflow_id_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.id_prefix = prefix.into();
        self
    }

    pub fn queue_map(&self) -> &QueueMap {
        &self.queue_map
    }

    /// Run `op` and wait for its result. `workflow_id`: a stable id makes a
    /// retried call deduplicate (a create's activity is at-least-once).
    /// `req.activity_options` sets the workflow's activity timeouts and
    /// retries (checked here first: a bad duration is a `Validation` error).
    /// With a workflow queue, `req.activity_queue` is set to the model's (or
    /// function's) queue from the map.
    pub async fn run(
        &self,
        op: Op,
        mut req: Request,
        workflow_id: Option<String>,
    ) -> Result<Value, ClientError> {
        let queue = if op == Op::Function {
            let name = req.method.as_deref().unwrap_or_default();
            self.queue_map.queue_for_function(name).ok_or_else(|| {
                ClientError::new(
                    Some(ErrorType::UnknownMethod),
                    format!("temporalize: no task queue for function '{name}'"),
                )
            })?
        } else {
            self.queue_map.queue_for(&req.model).ok_or_else(|| {
                ClientError::new(
                    Some(ErrorType::UnknownModel),
                    format!("temporalize: no task queue for model '{}'", req.model),
                )
            })?
        }
        .to_string();
        if let Some(o) = &req.activity_options {
            o.check().map_err(|f| ClientError::new(f.kind, f.message))?;
        }
        let queue = match &self.workflow_queue {
            Some(wf) => {
                req.activity_queue = Some(queue);
                wf.clone()
            }
            None => {
                req.activity_queue = None;
                queue
            }
        };
        let id = workflow_id.unwrap_or_else(|| {
            format!(
                "{}{}-{}-{}",
                self.id_prefix,
                if op == Op::Function {
                    req.method.as_deref().unwrap_or_default()
                } else {
                    req.model.as_str()
                },
                op.as_str(),
                uuid::Uuid::new_v4()
            )
        });
        let opts = WorkflowStartOptions::new(queue.as_str(), id.as_str())
            .maybe_execution_timeout(self.call_timeout)
            .build();
        let bounded = self.call_timeout.is_some();
        macro_rules! go {
            ($wf:ident) => {{
                let handle = self
                    .client
                    .start_workflow($wf::run, req, opts)
                    .await
                    .map_err(start_error)?;
                match handle.get_result(WorkflowGetResultOptions::default()).await {
                    Ok(v) => Ok(v),
                    Err(e) if bounded && !e.is_workflow_outcome() => {
                        // lost track of it (not its outcome): end it, so it
                        // does not run after the caller has given up
                        let _ = handle.terminate(WorkflowTerminateOptions::default()).await;
                        Err(get_result_error(e))
                    }
                    Err(e) => Err(get_result_error(e)),
                }
            }};
        }
        match op {
            Op::Create => go!(CreateWorkflow),
            Op::FindAll => go!(FindAllWorkflow),
            Op::FindOne => go!(FindOneWorkflow),
            Op::FindByPk => go!(FindByPkWorkflow),
            Op::Count => go!(CountWorkflow),
            Op::Update => go!(UpdateWorkflow),
            Op::Destroy => go!(DestroyWorkflow),
            Op::Select => go!(SelectWorkflow),
            Op::ClassMethod => go!(ClassMethodWorkflow),
            Op::InstanceMethod => go!(InstanceMethodWorkflow),
            Op::Mutate => go!(MutateWorkflow),
            Op::Csv => go!(CsvWorkflow),
            Op::Function => go!(FunctionWorkflow),
        }
    }
}
