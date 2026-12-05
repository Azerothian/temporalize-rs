//! # temporalize
//!
//! A Rust port of [gqlize](https://github.com/Azerothian/gqlize)'s
//! `temporalize`: [Temporal](https://temporal.io) activities, generic
//! workflows, per-model task queues and a client generated from an
//! [ormize](https://github.com/Azerothian/ormize-rs) registry. No GraphQL: it
//! drives the same model layer gqlize-rs does, so reads, writes, hooks,
//! permission gates and row scopes behave the same.
//!
//! - [`Temporalize`] runs an operation in-process: the guards (context,
//!   pagination, permitted filter / order / input fields, scoped bulk
//!   writes), the caller's row scope, then ormize's reader or writer. Results
//!   are projected to the fields the caller may read.
//! - Twelve operations ([`Op`]): TS temporalize's ten (`create`, `findAll`,
//!   `findOne`, `findByPk`, `count`, `update`, `destroy`, `select`,
//!   `classMethod`, `instanceMethod`), plus `mutate` (a whole mutation) and
//!   `csv` (a CSV upload's planned rows), which execute the writes an ormize
//!   `MutationPlugin` handed off. Each entry or row is guarded as its single
//!   operation would be.
//! - With the `temporal` feature, [`temporal`] wraps it: one activity per
//!   operation (`temporalize.create`, ...), the generic workflows
//!   (`createWorkflow`, ...), per-queue registration and a client.
//!
//! Every call carries a `context` (the caller); [`Options::resolve_permission`]
//! derives the permission gate from it. Caller errors are [`Failure`]s with
//! an [`ErrorType`] and must not be retried; database errors may be.
//!
//! **Activity names differ from TS temporalize** (`Task.create` there):
//! the Rust SDK registers activities by compile-time name, so the model
//! travels in the request. See [`names`].

pub mod engine;
pub mod guards;
pub mod names;
pub mod params;
pub mod queue;
#[cfg(feature = "temporal")]
pub mod temporal;

pub use engine::Temporalize;
pub use names::{
    ActivityConfig, CsvUpload, ErrorType, Failure, FindAllResult, Op, Request, RetryConfig,
    SortEntry, WireDuration,
};
pub use queue::{
    build_queue_map, list_models, resolve_queue_name, Options, Origin, QueueMap, ValidateFn,
    Validation,
};
