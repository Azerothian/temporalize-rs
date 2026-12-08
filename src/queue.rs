//! Options and the model ↔ task queue mapping.

use std::collections::BTreeMap;
use std::sync::Arc;

use ormize::adapter::Backend;
use ormize::permission::{Context, Permission};
use ormize::rls::runtime::RlsConfig;
use ormize::scope::ScopeMiss;
use ormize::Registry;
use serde::{Deserialize, Serialize};

/// What a [`Options::queue_name`] callback is handed.
pub struct QueueNameInput<'a> {
    pub model: &'a str,
    /// The backend's name (`sqlite`, `postgres`, `mysql`).
    pub datasource: &'a str,
}

/// Names a model's queue (a full override of the naming).
pub type QueueNameFn = Arc<dyn Fn(&QueueNameInput) -> String + Send + Sync>;

/// Derives the permission gate from a call's context (typically its role).
/// Return the same `Arc` per role: nothing is rebuilt per call either way,
/// but a stable identity keeps logs and caches meaningful.
pub type ResolvePermission = Arc<dyn Fn(&Context) -> Option<Arc<dyn Permission>> + Send + Sync>;

/// Whether a caller (its context) may call a function, by name. A refusal
/// looks like an unknown function.
pub type AuthorizeFunction = Arc<dyn Fn(&Context, &str) -> bool + Send + Sync>;

/// What an after-call hook is handed: the call, as the request hooks left
/// it (or as it came, when a hook refused it), and how it ended.
#[derive(Debug, Clone)]
pub struct Completion {
    pub op: crate::Op,
    pub request: crate::Request,
    pub origin: Origin,
    /// Whether every request hook passed the call: `request` is then as the
    /// hooks left it (a host's verified context). `false`: a hook refused
    /// it, and `request` is as it came (its context unverified).
    pub validated: bool,
    /// Whether the call writes (a mutating operation or a write function).
    pub mutating: bool,
    pub outcome: Result<serde_json::Value, crate::Failure>,
}

/// An after-call hook ([`Options::after`]): runs once the call's
/// transaction has committed or rolled back, so it cannot change or undo the
/// call (log, audit, count; record its own failures itself).
pub type AfterFn = Arc<
    dyn Fn(Arc<Completion>) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

/// Where a call came from: the worker's queue and, for an activity, the
/// workflow that scheduled it and any JSON-decoded Temporal headers. Empty for
/// an in-process [`crate::Temporalize::run`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Origin {
    pub queue: Option<String>,
    pub namespace: Option<String>,
    pub workflow_id: Option<String>,
    pub workflow_run_id: Option<String>,
    pub workflow_type: Option<String>,
    pub activity_type: Option<String>,
    /// JSON-decoded Temporal activity headers (for example `mw-run-scope`,
    /// `mw-run-principal`, `mw-run-dry` from a workflow engine interceptor).
    pub headers: BTreeMap<String, serde_json::Value>,
    /// When the activity times out on the server (its start-to-close or
    /// schedule-to-close, whichever is first): a call that writes rolls
    /// back instead of committing within [`crate::COMMIT_MARGIN`] of it, so
    /// a caller told the call timed out never finds it done later. `None`:
    /// no deadline (an in-process call).
    pub deadline: Option<std::time::SystemTime>,
}

/// What a [`ValidateFn`] is handed.
#[derive(Debug, Clone)]
pub struct Validation {
    pub op: crate::Op,
    pub request: crate::Request,
    pub origin: Origin,
}

/// A request hook: runs before anything else (before the context check,
/// the model lookup and the queue check), and returns the request to run,
/// possibly rewritten (a verified context in place of the one the workflow
/// carried), or a [`crate::Failure`] to refuse it (use a caller error, so
/// Temporal does not retry a refusal).
pub type ValidateFn = Arc<
    dyn Fn(
            Validation,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<crate::Request, crate::Failure>> + Send>,
        > + Send
        + Sync,
>;
/// What a commit fence ([`Options::commit_fence`]) is handed: a call that
/// succeeded and is about to commit, and its open transaction.
pub struct FenceCall<'a> {
    pub op: crate::Op,
    pub request: &'a crate::Request,
    pub origin: &'a Origin,
    /// The call's result (what it answers once committed).
    pub result: &'a serde_json::Value,
    /// The call's transaction (as the caller, under RLS when it has it).
    pub connection: &'a dyn ormize::adapter::Connection,
}

/// A commit fence: runs in a writing call's transaction just before it
/// commits (after the call succeeded, before the deadline check), so a host
/// can record the call in its own transaction (keyed by
/// [`Origin::workflow_id`]) and, on a timeout, take the same key to learn
/// for certain whether it committed (and keep a late commit from
/// succeeding). An `Err` rolls the call back and is its answer.
pub type CommitFenceFn = Arc<
    dyn for<'a> Fn(
            FenceCall<'a>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), crate::Failure>> + Send + 'a>,
        > + Send
        + Sync,
>;

/// TS `TemporalizeOptions`.
#[derive(Clone)]
pub struct Options {
    /// Prepended to every generated queue name.
    pub queue_prefix: Option<String>,
    /// Joins the queue name segments (default `"."`).
    pub queue_separator: String,
    /// Include the backend name so cross-backend models never collide
    /// (default `true`).
    pub include_datasource: bool,
    /// Per-model queue override. Wins over `queue_name`.
    pub queues: BTreeMap<String, String>,
    /// Full override of queue naming.
    pub queue_name: Option<QueueNameFn>,
    /// Allow-list of models (default: every registered model).
    pub models: Option<Vec<String>>,
    /// The permission gate per call. Without it nothing is gated; the
    /// context still reaches hooks and scopes.
    pub resolve_permission: Option<ResolvePermission>,
    /// Refuse every mutating operation.
    pub read_only: bool,
    /// Generate class-method operations (default `true`).
    pub expose_class_methods: bool,
    /// Generate instance-method operations (default `true`).
    pub expose_instance_methods: bool,
    /// Allow the regex filter operators (default `false`: a client-supplied
    /// pattern the database evaluates can be a ReDoS).
    pub regex_operators: bool,
    /// What a write the scope denies outright does (default silent).
    pub on_scope_miss: ScopeMiss,
    /// Postgres row-level security: each call runs in one transaction with
    /// the role and settings this finds in its context.
    pub rls: Option<RlsConfig>,
    /// Request hooks, in order; each gets the request the previous one
    /// returned.
    pub validate: Vec<ValidateFn>,
    /// After-call hooks, in order, for every call (refused ones too).
    pub after: Vec<AfterFn>,
    /// The functions' task queue when a [`crate::Function`] names none
    /// (default: the prefix and `functions`, e.g. `myapp.functions`).
    pub function_queue: Option<String>,
    /// Who may call which function (default: any caller with a context).
    pub authorize_function: Option<AuthorizeFunction>,
    /// The task queue the generic workflows (and `functionWorkflow`) run on,
    /// apart from their activities (default none: each workflow runs on its
    /// model's or function's queue, as its activity does). Recorded in the
    /// [`QueueMap`], so a client starts workflows there and has each
    /// workflow schedule its activity on the model's or function's queue
    /// ([`crate::Request::activity_queue`]).
    pub workflow_queue: Option<String>,
    /// The commit fence (see [`CommitFenceFn`]): none by default.
    pub commit_fence: Option<CommitFenceFn>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            queue_prefix: None,
            queue_separator: ".".into(),
            include_datasource: true,
            queues: BTreeMap::new(),
            queue_name: None,
            models: None,
            resolve_permission: None,
            read_only: false,
            expose_class_methods: true,
            expose_instance_methods: true,
            regex_operators: false,
            on_scope_miss: ScopeMiss::Silent,
            rls: None,
            validate: Vec::new(),
            after: Vec::new(),
            function_queue: None,
            authorize_function: None,
            workflow_queue: None,
            commit_fence: None,
        }
    }
}

impl Options {
    pub fn queue_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.queue_prefix = Some(prefix.into());
        self
    }

    pub fn queue(mut self, model: impl Into<String>, queue: impl Into<String>) -> Self {
        self.queues.insert(model.into(), queue.into());
        self
    }

    pub fn models<I, S>(mut self, models: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.models = Some(models.into_iter().map(Into::into).collect());
        self
    }

    pub fn resolve_permission<F>(mut self, f: F) -> Self
    where
        F: Fn(&Context) -> Option<Arc<dyn Permission>> + Send + Sync + 'static,
    {
        self.resolve_permission = Some(Arc::new(f));
        self
    }

    pub fn read_only(mut self, on: bool) -> Self {
        self.read_only = on;
        self
    }

    /// Add a request hook (see [`ValidateFn`]).
    pub fn validate<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Validation) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<crate::Request, crate::Failure>> + Send + 'static,
    {
        self.validate.push(Arc::new(move |v| Box::pin(f(v))));
        self
    }

    pub fn rls(mut self, config: RlsConfig) -> Self {
        self.rls = Some(config);
        self
    }

    /// Add an after-call hook (see [`AfterFn`]).
    pub fn after<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<Completion>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.after.push(Arc::new(move |c| Box::pin(f(c))));
        self
    }

    pub fn function_queue(mut self, queue: impl Into<String>) -> Self {
        self.function_queue = Some(queue.into());
        self
    }

    /// Set the commit fence (see [`CommitFenceFn`]).
    pub fn commit_fence<F>(mut self, f: F) -> Self
    where
        F: for<'a> Fn(
                FenceCall<'a>,
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<(), crate::Failure>> + Send + 'a>,
            > + Send
            + Sync
            + 'static,
    {
        self.commit_fence = Some(Arc::new(f));
        self
    }

    /// Run the generic workflows on `queue` (see [`Options::workflow_queue`]).
    pub fn workflow_queue(mut self, queue: impl Into<String>) -> Self {
        self.workflow_queue = Some(queue.into());
        self
    }

    pub fn authorize_function<F>(mut self, f: F) -> Self
    where
        F: Fn(&Context, &str) -> bool + Send + Sync + 'static,
    {
        self.authorize_function = Some(Arc::new(f));
        self
    }

    /// The functions' default queue: [`Options::function_queue`], else the
    /// prefix and `functions`.
    pub fn default_function_queue(&self) -> String {
        if let Some(q) = &self.function_queue {
            return q.clone();
        }
        [self.queue_prefix.as_deref(), Some("functions")]
            .into_iter()
            .flatten()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(&self.queue_separator)
    }
}

/// Both directions of the mapping. Plain JSON, so a client process needs no
/// registry and no database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueMap {
    /// model → task queue
    pub by_model: BTreeMap<String, String>,
    /// task queue → the models it hosts, in registration order
    pub by_queue: BTreeMap<String, Vec<String>>,
    /// function → task queue
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_function: BTreeMap<String, String>,
    /// task queue → the functions it hosts, sorted
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub functions_by_queue: BTreeMap<String, Vec<String>>,
    /// The generic workflows' own queue ([`Options::workflow_queue`]); none:
    /// each runs on its activity's queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_queue: Option<String>,
}

impl QueueMap {
    pub fn queue_for(&self, model: &str) -> Option<&str> {
        self.by_model.get(model).map(String::as_str)
    }

    /// Every model hosted on `queue`, in registration order.
    pub fn models_on(&self, queue: &str) -> &[String] {
        self.by_queue.get(queue).map(Vec::as_slice).unwrap_or(&[])
    }

    /// A function's task queue.
    pub fn queue_for_function(&self, function: &str) -> Option<&str> {
        self.by_function.get(function).map(String::as_str)
    }

    /// Every function hosted on `queue`, sorted.
    pub fn functions_on(&self, queue: &str) -> &[String] {
        self.functions_by_queue
            .get(queue)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// The queue a call's generic workflow runs on: the workflow queue, else
    /// `activity_queue` (the model's or function's).
    pub fn workflow_queue_for<'a>(&'a self, activity_queue: &'a str) -> &'a str {
        self.workflow_queue.as_deref().unwrap_or(activity_queue)
    }

    /// Every activity task queue in this map (models' and functions'),
    /// sorted; the workflow queue is [`QueueMap::workflow_queue`].
    pub fn queues(&self) -> Vec<String> {
        let mut queues: Vec<String> = self
            .by_queue
            .keys()
            .chain(self.functions_by_queue.keys())
            .cloned()
            .collect();
        queues.sort();
        queues.dedup();
        queues
    }

    /// The activity names served by `queue`: its models' per-model
    /// activities (`<model-service>.<op>`), then its functions.
    pub fn activity_names_for_queue(&self, queue: &str) -> Vec<String> {
        let mut names = Vec::new();
        for model in self.models_on(queue) {
            for op in crate::Op::ALL {
                names.push(op.activity(model));
            }
        }
        names.extend(self.functions_on(queue).iter().cloned());
        names
    }

    /// Every activity name in this map: the per-model activities, then the
    /// functions.
    pub fn all_activity_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for model in self.by_model.keys() {
            for op in crate::Op::ALL {
                names.push(op.activity(model));
            }
        }
        names.extend(self.by_function.keys().cloned());
        names
    }

    pub(crate) fn add_function(&mut self, function: &str, queue: &str) {
        self.by_function.insert(function.into(), queue.into());
        let on = self.functions_by_queue.entry(queue.into()).or_default();
        on.push(function.into());
        on.sort();
    }
}

/// The backend's name, as the queue's datasource segment.
pub fn datasource(backend: Backend) -> &'static str {
    match backend {
        Backend::Sqlite => "sqlite",
        Backend::Postgres => "postgres",
        Backend::MySql => "mysql",
    }
}

/// The models the options allow, in registration order.
pub fn list_models(registry: &Registry, options: &Options) -> Vec<String> {
    registry
        .models
        .keys()
        .filter(|name| {
            options
                .models
                .as_ref()
                .is_none_or(|allowed| allowed.iter().any(|a| a == *name))
        })
        .cloned()
        .collect()
}

/// `prefix + datasource + model`, joined by the separator
/// (`myapp.postgres.Task`); a `queues` entry wins, then `queue_name`.
pub fn resolve_queue_name(model: &str, backend: Backend, options: &Options) -> String {
    if let Some(q) = options.queues.get(model) {
        return q.clone();
    }
    let ds = datasource(backend);
    if let Some(f) = &options.queue_name {
        return f(&QueueNameInput {
            model,
            datasource: ds,
        });
    }
    [
        options.queue_prefix.as_deref(),
        options.include_datasource.then_some(ds),
        Some(model),
    ]
    .into_iter()
    .flatten()
    .filter(|s| !s.is_empty())
    .collect::<Vec<_>>()
    .join(&options.queue_separator)
}

/// The map for every allowed model.
pub fn build_queue_map(registry: &Registry, backend: Backend, options: &Options) -> QueueMap {
    let mut map = QueueMap {
        workflow_queue: options.workflow_queue.clone(),
        ..Default::default()
    };
    for model in list_models(registry, options) {
        let queue = resolve_queue_name(&model, backend, options);
        map.by_queue
            .entry(queue.clone())
            .or_default()
            .push(model.clone());
        map.by_model.insert(model, queue);
    }
    map
}
