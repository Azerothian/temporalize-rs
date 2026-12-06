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
}

impl QueueMap {
    pub fn queue_for(&self, model: &str) -> Option<&str> {
        self.by_model.get(model).map(String::as_str)
    }

    /// Every model hosted on `queue`, in registration order.
    pub fn models_on(&self, queue: &str) -> &[String] {
        self.by_queue.get(queue).map(Vec::as_slice).unwrap_or(&[])
    }

    /// Every task queue in this map, sorted.
    pub fn queues(&self) -> Vec<String> {
        self.by_queue.keys().cloned().collect()
    }

    /// All per-model activity names (`<model-service>.<op>`) served by `queue`.
    pub fn activity_names_for_queue(&self, queue: &str) -> Vec<String> {
        let mut names = Vec::new();
        for model in self.models_on(queue) {
            for op in crate::Op::ALL {
                names.push(op.activity(model));
            }
        }
        names
    }

    /// All per-model activity names across every queue in this map.
    pub fn all_activity_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for model in self.by_model.keys() {
            for op in crate::Op::ALL {
                names.push(op.activity(model));
            }
        }
        names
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
    let mut map = QueueMap::default();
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
