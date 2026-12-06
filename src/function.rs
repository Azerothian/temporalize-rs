//! Named functions: activities that are not one model operation (a business
//! rule, a call that touches several models, a check), run through the same
//! pipeline as the model operations.
//!
//! A [`Function`] is registered on a [`crate::Temporalize`] under a name
//! `<service>.<verb>` (`invoice.issue`, `org.close`). A call runs:
//!
//! 1. the request hooks ([`crate::Options::validate`], with [`Op::Function`]
//!    and the name in [`Request::method`]): where a host verifies the
//!    caller and rewrites the context;
//! 2. the context guard, then [`crate::Options::authorize_function`] (a
//!    refusal looks like an unknown function), then the read-only guard for
//!    a function that writes;
//! 3. the handler, in one transaction: with Postgres row-level security
//!    ([`crate::Options::rls`]) every call; without it, a function that
//!    writes. The handler's [`FunctionCx::run`] runs model operations in that
//!    same transaction, under the caller's gates and scope, so a function's
//!    writes commit or roll back together;
//! 4. the after-call hooks ([`crate::Options::after`]).
//!
//! With the `temporal` feature each function is an activity named after it,
//! on its queue ([`Function::on_queue`], else
//! [`crate::Options::function_queue`]).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use ormize::permission::Permission;
use ormize::scope::ScopeCx;
use ormize::Registry;
use serde_json::Value;

use crate::engine::Temporalize;
use crate::names::{ErrorType, Failure, Op, Request};
use crate::queue::Origin;

/// What a [`FunctionHandler`] returns.
pub type FunctionFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, Failure>> + Send + 'a>>;

/// A function's body: the call's context ([`FunctionCx`]) and its argument
/// ([`Request::input`], `null` when absent). Return a caller [`Failure`] for
/// anything the caller must not retry.
///
/// Any `Fn(&FunctionCx, Value) -> FunctionFuture` closure is one; [`handler`]
/// helps the compiler see that.
pub trait FunctionHandler: Send + Sync + 'static {
    fn call<'a>(&'a self, cx: &'a FunctionCx<'a>, input: Value) -> FunctionFuture<'a>;
}

impl<F> FunctionHandler for F
where
    F: for<'a> Fn(&'a FunctionCx<'a>, Value) -> FunctionFuture<'a> + Send + Sync + 'static,
{
    fn call<'a>(&'a self, cx: &'a FunctionCx<'a>, input: Value) -> FunctionFuture<'a> {
        self(cx, input)
    }
}

/// Pins a closure to the [`FunctionHandler`] signature:
///
/// ```ignore
/// Function::write("note.archive", handler(|cx, input| Box::pin(async move {
///     cx.run(Op::Update, Request { model: "Note".into(), input: Some(json!({"archived": true})),
///         where_: Some(json!({"id": {"eq": input["id"]}})), ..Default::default() }).await
/// })))
/// ```
pub fn handler<F>(f: F) -> F
where
    F: for<'a> Fn(&'a FunctionCx<'a>, Value) -> FunctionFuture<'a> + Send + Sync + 'static,
{
    f
}

/// A named function to register ([`crate::Temporalize::function`]).
#[derive(Clone)]
pub struct Function {
    pub(crate) name: String,
    pub(crate) mutating: bool,
    pub(crate) queue: Option<String>,
    pub(crate) handler: Arc<dyn FunctionHandler>,
}

impl Function {
    /// A function that only reads: refused nothing by
    /// [`crate::Options::read_only`], and its [`FunctionCx::run`] refuses a
    /// model operation that writes.
    pub fn read(name: impl Into<String>, handler: impl FunctionHandler) -> Self {
        Function {
            name: name.into(),
            mutating: false,
            queue: None,
            handler: Arc::new(handler),
        }
    }

    /// A function that writes: refused when read-only, and run in a
    /// transaction even without row-level security.
    pub fn write(name: impl Into<String>, handler: impl FunctionHandler) -> Self {
        Function {
            mutating: true,
            ..Function::read(name, handler)
        }
    }

    /// The task queue its activity runs on (default
    /// [`crate::Options::function_queue`]).
    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn mutating(&self) -> bool {
        self.mutating
    }
}

impl std::fmt::Debug for Function {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Function")
            .field("name", &self.name)
            .field("mutating", &self.mutating)
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}

/// `<service>.<verb>`: a lowercase kebab-case service, a dot, and a verb
/// that starts with a lowercase letter (letters, digits, `_`).
pub fn valid_function_name(name: &str) -> bool {
    let Some((service, verb)) = name.split_once('.') else {
        return false;
    };
    let lower = |c: char| c.is_ascii_lowercase();
    service.starts_with(lower)
        && service
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && verb.starts_with(lower)
        && verb.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// One function call: who calls, from where, and the call's transaction.
pub struct FunctionCx<'a> {
    pub(crate) engine: &'a Temporalize,
    pub(crate) name: &'a str,
    pub(crate) mutating: bool,
    pub(crate) request: &'a Request,
    pub(crate) origin: &'a Origin,
    pub(crate) permission: Option<Arc<dyn Permission>>,
    pub(crate) sc: ScopeCx,
}

impl FunctionCx<'_> {
    /// The function's name.
    pub fn name(&self) -> &str {
        self.name
    }

    /// The caller's context, as the request hooks left it.
    pub fn context(&self) -> &Value {
        &self.request.context
    }

    /// The whole request (its `args`, `id`, `where` ... are the function's
    /// to read as it likes).
    pub fn request(&self) -> &Request {
        self.request
    }

    /// Where the call came from (its workflow, for an activity).
    pub fn origin(&self) -> &Origin {
        self.origin
    }

    /// The caller's permission gate ([`crate::Options::resolve_permission`]).
    pub fn permission(&self) -> Option<&Arc<dyn Permission>> {
        self.permission.as_ref()
    }

    /// The caller's scope, with the call's transaction: for ormize reads
    /// and writes the function makes itself.
    pub fn scope(&self) -> &ScopeCx {
        &self.sc
    }

    pub fn registry(&self) -> &Arc<Registry> {
        self.engine.registry()
    }

    /// Run a model operation as the caller, in this call's transaction (its
    /// writes commit with the function's). The request's context is the
    /// caller's whatever `req` says. A read function may not write.
    pub async fn run(&self, op: Op, mut req: Request) -> Result<Value, Failure> {
        if op == Op::Function {
            return Err(Failure::caller(
                ErrorType::Validation,
                "temporalize: a function calls another one through its workflow, not run",
            ));
        }
        if op.mutating() && !self.mutating {
            return Err(Failure::caller(
                ErrorType::Forbidden,
                format!(
                    "temporalize: '{}' is a read function and may not {}",
                    self.name,
                    op.as_str()
                ),
            ));
        }
        req.context = self.request.context.clone();
        self.engine
            .run_in(op, &req, self.permission.clone(), self.sc.clone())
            .await
    }
}
