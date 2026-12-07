//! The wire contract both halves share: operation, activity and workflow
//! names, request shapes and error types.
//!
//! Each model gets its own task queue and its own per-model activity names
//! (`<model-service>.<op>`, e.g. `task.create`, `order-item.findAll`), matching
//! the lowercase kebab-case `<service>.<verb>` grammar used by workflow DSLs.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Convert a model name into its lowercase kebab-case activity service prefix
/// (`[a-z][a-z0-9-]*`):
///
/// - `"Task"` → `"task"`
/// - `"OrderItem"` → `"order-item"`
/// - `"HTTPRequest"` → `"http-request"`
/// - `"user_profile"` → `"user-profile"`
pub fn model_service_name(model: &str) -> String {
    let chars: Vec<char> = model.chars().collect();
    let mut out = String::with_capacity(model.len() + 4);
    let mut prev_hyphen = true;
    for (i, &c) in chars.iter().enumerate() {
        if c == '_' || c == '-' || c.is_whitespace() {
            if !prev_hyphen {
                out.push('-');
                prev_hyphen = true;
            }
            continue;
        }
        if !c.is_ascii_alphanumeric() {
            continue;
        }
        if c.is_ascii_uppercase() && !prev_hyphen {
            let prev = i.checked_sub(1).map(|j| chars[j]);
            let next = chars.get(i + 1).copied();
            let boundary = prev.is_some_and(|p| p.is_ascii_lowercase() || p.is_ascii_digit())
                || (prev.is_some_and(|p| p.is_ascii_uppercase())
                    && next.is_some_and(|n| n.is_ascii_lowercase()));
            if boundary {
                out.push('-');
            }
        }
        out.push(c.to_ascii_lowercase());
        prev_hyphen = false;
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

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
    /// A named function ([`crate::Function`], the name in
    /// [`Request::method`]): not a model operation, so not in [`Op::ALL`].
    Function,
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
            Op::Function => "function",
        }
    }

    /// Parse a model operation from its camelCase name (`"findAll"`).
    pub fn from_str_name(name: &str) -> Option<Op> {
        Self::ALL.into_iter().find(|op| op.as_str() == name)
    }

    /// The per-model activity name that runs this operation:
    /// `<model-service>.<op>` (e.g. `task.create`, `order-item.findAll`).
    pub fn activity(self, model: &str) -> String {
        format!("{}.{}", model_service_name(model), self.as_str())
    }

    /// The generic workflow that runs it: `findAllWorkflow` (TS names).
    pub fn workflow(self) -> String {
        format!("{}Workflow", self.as_str())
    }

    /// Whether it writes (gated, transactional, refused when read-only).
    /// A [`Op::Function`] says so itself ([`crate::Function::mutating`]).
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
    /// The call ran out of time: no worker took it before its deadline, or
    /// it would have committed after it (and rolled back instead), or its
    /// commit, started [`crate::COMMIT_MARGIN`] before the deadline, was
    /// still running when the server gave up on it. Only that last case
    /// writes anything: a host that must tell them apart fences the commit
    /// (records it in the call's own transaction, keyed by the workflow,
    /// and checks the record on a timeout). Not a refusal.
    #[serde(rename = "TemporalizeUnavailable")]
    Unavailable,
}

impl ErrorType {
    pub const ALL: [ErrorType; 8] = [
        ErrorType::ContextMissing,
        ErrorType::UnknownModel,
        ErrorType::UnknownMethod,
        ErrorType::Forbidden,
        ErrorType::Validation,
        ErrorType::NotFound,
        ErrorType::UnscopedMutation,
        ErrorType::Unavailable,
    ];

    /// The type named `name` (an `ApplicationFailure`'s type), if any.
    pub fn from_name(name: &str) -> Option<ErrorType> {
        Self::ALL.into_iter().find(|k| k.as_str() == name)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ErrorType::ContextMissing => "TemporalizeContextMissing",
            ErrorType::UnknownModel => "TemporalizeUnknownModel",
            ErrorType::UnknownMethod => "TemporalizeUnknownMethod",
            ErrorType::Forbidden => "TemporalizeForbidden",
            ErrorType::Validation => "TemporalizeValidation",
            ErrorType::NotFound => "TemporalizeNotFound",
            ErrorType::UnscopedMutation => "TemporalizeUnscopedMutation",
            ErrorType::Unavailable => "TemporalizeUnavailable",
        }
    }
}

/// What a caller is told when its call ran out of time
/// ([`ErrorType::Unavailable`]).
pub const OUT_OF_TIME: &str =
    "temporalize: no worker was available to finish the call in time; try again";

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

    /// The call ran out of time ([`ErrorType::Unavailable`]).
    pub fn out_of_time() -> Self {
        Failure::caller(ErrorType::Unavailable, OUT_OF_TIME)
    }

    /// Whether the caller was refused (a caller error other than
    /// [`ErrorType::Unavailable`], which is a failure to run in time).
    pub fn refused(&self) -> bool {
        matches!(self.kind, Some(k) if k != ErrorType::Unavailable)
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
    /// May be omitted when calling a per-model activity (the activity name
    /// supplies the model). Ignored by a function.
    #[serde(default)]
    pub model: String,
    /// The caller's context (must be an object by the time guards run; may be
    /// omitted on the wire when a `validate` hook populates it from
    /// [`crate::Origin::headers`]).
    #[serde(default)]
    pub context: Value,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "where")]
    pub where_: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_by: Option<Vec<SortEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<Value>,
    /// A write's input; a function's argument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// Required to update / delete / select with an empty `where`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
    /// The primary key (`findByPk`, `instanceMethod`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// `classMethod` / `instanceMethod`; for [`Op::Function`], the
    /// function's name (a function's activity supplies it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Value>,
    /// `mutate`: the mutation's entries. On the wire a gqlize mutation's
    /// arguments (`{ "create": [...], "update": [...], "apply": {...} }`);
    /// an absent list is empty.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "mutation_wire"
    )]
    pub mutation: Option<ormize::write::MutationArgs>,
    /// `csv`: the upload's operation, planned rows and transforms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub csv: Option<CsvUpload>,
    /// The generic workflow's options for the activity it runs (TS
    /// `activityOptions`); the default is a 60 s start-to-close timeout.
    /// Activities ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_options: Option<ActivityConfig>,
    /// The task queue the generic workflow schedules its activity on (the
    /// model's or the function's queue, when the workflow runs on a
    /// workflow queue of its own); absent: the workflow's own queue.
    /// [`crate::temporal::TemporalizeClient`] fills it in from the
    /// [`crate::QueueMap`] when it starts workflows on a workflow queue.
    /// Activities ignore it (the workflow takes it out of the request it
    /// hands on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

/// A CSV upload's writes: one operation, the planned rows (1-based row
/// numbers, each row's `input` / `where`) and the upload's transforms.
///
/// On the wire (TS ormize's `CsvOperation` / `CsvRowArgs` names):
/// `{ "op": "create", "rows": [{ "row": 1, "input": {...}, "where": {...} }],
/// "apply": {...} }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CsvUpload {
    #[serde(with = "csv_op")]
    pub op: ormize::csv::CsvOperation,
    #[serde(with = "csv_rows")]
    pub rows: Vec<(usize, ormize::csv::RowArgs)>,
    /// The upload's transforms (ormize `CsvRequest::apply`, the plugin's
    /// `CsvCall::apply`), run on every created / updated row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply: Option<Map<String, Value>>,
}

impl CsvUpload {
    pub fn new(op: ormize::csv::CsvOperation, rows: Vec<(usize, ormize::csv::RowArgs)>) -> Self {
        CsvUpload {
            op,
            rows,
            apply: None,
        }
    }

    pub fn apply(mut self, apply: Option<Map<String, Value>>) -> Self {
        self.apply = apply;
        self
    }
}

impl From<ormize::plugin::CsvCall> for CsvUpload {
    /// A handed-off upload (its model and context travel in the [`Request`]).
    fn from(call: ormize::plugin::CsvCall) -> Self {
        CsvUpload {
            op: call.op,
            rows: call.rows,
            apply: call.apply,
        }
    }
}

mod csv_op {
    use ormize::csv::CsvOperation;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(op: &CsvOperation, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(op.name())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<CsvOperation, D::Error> {
        let name = String::deserialize(d)?;
        match name.as_str() {
            "create" => Ok(CsvOperation::Create),
            "update" => Ok(CsvOperation::Update),
            "delete" => Ok(CsvOperation::Delete),
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["create", "update", "delete"],
            )),
        }
    }
}

mod csv_rows {
    use ormize::csv::RowArgs;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::Value;

    #[derive(Serialize, Deserialize)]
    struct Row {
        row: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "where")]
        where_: Option<Value>,
    }

    pub fn serialize<S: Serializer>(rows: &[(usize, RowArgs)], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(rows.iter().map(|(row, a)| Row {
            row: *row,
            input: a.input.clone(),
            where_: a.where_.clone(),
        }))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(usize, RowArgs)>, D::Error> {
        Ok(Vec::<Row>::deserialize(d)?
            .into_iter()
            .map(|r| {
                (
                    r.row,
                    RowArgs {
                        input: r.input,
                        where_: r.where_,
                    },
                )
            })
            .collect())
    }
}

mod mutation_wire {
    use ormize::write::MutationArgs;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::{Map, Value};

    #[derive(Serialize, Deserialize)]
    struct Wire {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        apply: Option<Map<String, Value>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        create: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        update: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delete: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        restore: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        select: Vec<Value>,
    }

    pub fn serialize<S: Serializer>(m: &Option<MutationArgs>, s: S) -> Result<S::Ok, S::Error> {
        m.as_ref()
            .map(|m| Wire {
                apply: m.apply.clone(),
                create: m.create.clone(),
                update: m.update.clone(),
                delete: m.delete.clone(),
                restore: m.restore.clone(),
                select: m.select.clone(),
            })
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<MutationArgs>, D::Error> {
        Ok(Option::<Wire>::deserialize(d)?.map(|w| MutationArgs {
            apply: w.apply,
            create: w.create,
            update: w.update,
            delete: w.delete,
            restore: w.restore,
            select: w.select,
        }))
    }
}

/// A duration as TS Temporal takes one: milliseconds, or an `ms`-style
/// string (`"1 minute"`, `"30s"`, `"500ms"`, `"2h"`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WireDuration {
    Millis(f64),
    Text(String),
}

impl WireDuration {
    pub fn to_duration(&self) -> Result<std::time::Duration, String> {
        let ms = match self {
            WireDuration::Millis(ms) => *ms,
            WireDuration::Text(t) => {
                parse_ms(t).ok_or_else(|| format!("'{t}' is not a duration"))?
            }
        };
        if !ms.is_finite() || ms < 0.0 {
            return Err(format!("{ms} is not a duration"));
        }
        Ok(std::time::Duration::from_secs_f64(ms / 1000.0))
    }
}

impl From<std::time::Duration> for WireDuration {
    fn from(d: std::time::Duration) -> Self {
        WireDuration::Millis(d.as_secs_f64() * 1000.0)
    }
}

/// `ms`'s parse: a number and an optional unit (milliseconds when none).
fn parse_ms(text: &str) -> Option<f64> {
    let t = text.trim();
    let split = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '-'))
        .unwrap_or(t.len());
    let n: f64 = t[..split].parse().ok()?;
    let unit = t[split..].trim().to_ascii_lowercase();
    let factor = match unit.as_str() {
        "" | "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => 1.0,
        "s" | "sec" | "secs" | "second" | "seconds" => 1000.0,
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000.0,
        "d" | "day" | "days" => 86_400_000.0,
        "w" | "week" | "weeks" => 604_800_000.0,
        "y" | "yr" | "yrs" | "year" | "years" => 31_557_600_000.0,
        _ => return None,
    };
    Some(n * factor)
}

/// TS `RetryPolicy`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_interval: Option<WireDuration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_coefficient: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_interval: Option<WireDuration>,
    /// 0 (the default): unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub non_retryable_error_types: Vec<String>,
}

/// TS `ActivityOptions`, as a generic workflow takes them in its input
/// (`activityOptions`). Unset timeouts are the SDK's defaults, except that
/// with neither close timeout set the start-to-close timeout is 60 s.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_to_close_timeout: Option<WireDuration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_to_close_timeout: Option<WireDuration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_to_start_timeout: Option<WireDuration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_timeout: Option<WireDuration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,
}

impl ActivityConfig {
    /// Only a start-to-close timeout.
    pub fn start_to_close(d: std::time::Duration) -> Self {
        ActivityConfig {
            start_to_close_timeout: Some(d.into()),
            ..Default::default()
        }
    }

    /// Every duration parses (a caller error otherwise).
    pub fn check(&self) -> Result<(), Failure> {
        let all = [
            &self.start_to_close_timeout,
            &self.schedule_to_close_timeout,
            &self.schedule_to_start_timeout,
            &self.heartbeat_timeout,
        ];
        let retry = self.retry.as_ref();
        for d in all
            .into_iter()
            .chain(retry.map(|r| &r.initial_interval))
            .chain(retry.map(|r| &r.maximum_interval))
            .flatten()
        {
            d.to_duration().map_err(|e| {
                Failure::caller(
                    ErrorType::Validation,
                    format!("temporalize: activityOptions: {e}"),
                )
            })?;
        }
        Ok(())
    }
}

impl Request {
    pub fn new(model: impl Into<String>, context: Value) -> Self {
        Request {
            model: model.into(),
            context,
            ..Default::default()
        }
    }

    /// A call of the function `name` ([`Op::Function`]); its argument goes
    /// in [`Request::input`].
    pub fn function(name: impl Into<String>, context: Value) -> Self {
        Request {
            method: Some(name.into()),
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

    pub fn mutation(mut self, m: ormize::write::MutationArgs) -> Self {
        self.mutation = Some(m);
        self
    }

    pub fn csv(mut self, upload: CsvUpload) -> Self {
        self.csv = Some(upload);
        self
    }

    /// The generic workflow's activity options (timeouts, retries).
    pub fn activity_options(mut self, options: ActivityConfig) -> Self {
        self.activity_options = Some(options);
        self
    }

    /// The generic workflow's activity queue (see [`Request::activity_queue`]).
    pub fn activity_queue(mut self, queue: impl Into<String>) -> Self {
        self.activity_queue = Some(queue.into());
        self
    }
}

/// `findAll`'s result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FindAllResult {
    pub total: u64,
    pub rows: Vec<Map<String, Value>>,
}
