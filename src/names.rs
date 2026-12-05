//! The wire contract both halves share: operation, activity and workflow
//! names, request shapes and error types.
//!
//! **One difference from TS temporalize.** It registers an activity per model
//! (`Task.create`); the Rust Temporal SDK only registers activities whose
//! names are fixed at compile time, while models come from a registry at run
//! time. So each operation is one activity (`temporalize.create`) and the
//! request names the model. Queues are still per model, and a worker refuses
//! a model its queue does not host.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// An operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Op {
    Create,
    FindAll,
    FindOne,
    FindByPk,
    Count,
    Update,
    Destroy,
    Select,
    ClassMethod,
    InstanceMethod,
    /// A whole gqlize mutation (`create` / `update` / `delete` / `restore` /
    /// `select` entries and `apply`), as an ormize `MutationPlugin` hands it
    /// off ([`Request::mutation`]).
    Mutate,
    /// A CSV upload's planned rows ([`Request::csv`]), as an ormize
    /// `MutationPlugin` hands them off.
    Csv,
}

impl Op {
    pub const ALL: [Op; 12] = [
        Op::Create,
        Op::FindAll,
        Op::FindOne,
        Op::FindByPk,
        Op::Count,
        Op::Update,
        Op::Destroy,
        Op::Select,
        Op::ClassMethod,
        Op::InstanceMethod,
        Op::Mutate,
        Op::Csv,
    ];

    /// `"findAll"`
    pub fn as_str(self) -> &'static str {
        match self {
            Op::Create => "create",
            Op::FindAll => "findAll",
            Op::FindOne => "findOne",
            Op::FindByPk => "findByPk",
            Op::Count => "count",
            Op::Update => "update",
            Op::Destroy => "destroy",
            Op::Select => "select",
            Op::ClassMethod => "classMethod",
            Op::InstanceMethod => "instanceMethod",
            Op::Mutate => "mutate",
            Op::Csv => "csv",
        }
    }

    /// The activity that runs it: `temporalize.findAll`.
    pub fn activity(self) -> String {
        format!("temporalize.{}", self.as_str())
    }

    /// The generic workflow that runs it: `findAllWorkflow` (TS names).
    pub fn workflow(self) -> String {
        format!("{}Workflow", self.as_str())
    }

    /// Whether it writes (gated, transactional, refused when read-only).
    pub fn mutating(self) -> bool {
        matches!(
            self,
            Op::Create
                | Op::Update
                | Op::Destroy
                | Op::Select
                | Op::ClassMethod
                | Op::Mutate
                | Op::Csv
        )
    }
}

/// Error types carried on the non-retryable failures (the TS `ErrorType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorType {
    #[serde(rename = "TemporalizeContextMissing")]
    ContextMissing,
    #[serde(rename = "TemporalizeUnknownModel")]
    UnknownModel,
    #[serde(rename = "TemporalizeUnknownMethod")]
    UnknownMethod,
    #[serde(rename = "TemporalizeForbidden")]
    Forbidden,
    #[serde(rename = "TemporalizeValidation")]
    Validation,
    #[serde(rename = "TemporalizeNotFound")]
    NotFound,
    #[serde(rename = "TemporalizeUnscopedMutation")]
    UnscopedMutation,
}

impl ErrorType {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorType::ContextMissing => "TemporalizeContextMissing",
            ErrorType::UnknownModel => "TemporalizeUnknownModel",
            ErrorType::UnknownMethod => "TemporalizeUnknownMethod",
            ErrorType::Forbidden => "TemporalizeForbidden",
            ErrorType::Validation => "TemporalizeValidation",
            ErrorType::NotFound => "TemporalizeNotFound",
            ErrorType::UnscopedMutation => "TemporalizeUnscopedMutation",
        }
    }
}

/// Why an operation failed. A caller error (`kind` set) is permanent and
/// must not be retried; anything else (a database error) may be.
#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub kind: Option<ErrorType>,
    pub message: String,
}

impl Failure {
    /// A caller error: non-retryable.
    pub fn caller(kind: ErrorType, message: impl Into<String>) -> Self {
        Failure {
            kind: Some(kind),
            message: message.into(),
        }
    }

    /// A transient error: the retry policy applies.
    pub fn transient(message: impl Into<String>) -> Self {
        Failure {
            kind: None,
            message: message.into(),
        }
    }

    pub fn retryable(&self) -> bool {
        self.kind.is_none()
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            Some(k) => write!(f, "{}: {}", k.as_str(), self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for Failure {}

/// A sort entry: `"name"` or `["name", "DESC"]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SortEntry {
    Field(String),
    Directed(String, String),
}

/// Every operation's request. Fields an operation does not use are ignored.
/// `context` is required: it identifies the caller.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    /// The model (resolved case-insensitively; unknown names are refused).
    pub model: String,
    pub context: Value,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "where")]
    pub where_: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_by: Option<Vec<SortEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// Required to update / delete / select with an empty `where`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
    /// The primary key (`findByPk`, `instanceMethod`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// `classMethod` / `instanceMethod`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Value>,
    /// `mutate`: the mutation's entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutation: Option<ormize::write::MutationArgs>,
    /// `csv`: the upload's operation and planned rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub csv: Option<CsvUpload>,
}

/// A CSV upload's writes: one operation, the planned rows (1-based row
/// numbers, each row's `input` / `where`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CsvUpload {
    pub op: ormize::csv::CsvOperation,
    pub rows: Vec<(usize, ormize::csv::RowArgs)>,
}

impl Request {
    pub fn new(model: impl Into<String>, context: Value) -> Self {
        Request {
            model: model.into(),
            context,
            ..Default::default()
        }
    }

    pub fn where_(mut self, w: Value) -> Self {
        self.where_ = Some(w);
        self
    }

    pub fn input(mut self, i: Value) -> Self {
        self.input = Some(i);
        self
    }

    pub fn order_by(mut self, o: Vec<SortEntry>) -> Self {
        self.order_by = Some(o);
        self
    }

    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n.into());
        self
    }

    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(n.into());
        self
    }

    pub fn all(mut self) -> Self {
        self.all = true;
        self
    }

    pub fn id(mut self, id: Value) -> Self {
        self.id = Some(id);
        self
    }

    pub fn method(mut self, m: impl Into<String>, args: Option<Value>) -> Self {
        self.method = Some(m.into());
        self.args = args;
        self
    }
}

/// `findAll`'s result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FindAllResult {
    pub total: u64,
    pub rows: Vec<Map<String, Value>>,
}
