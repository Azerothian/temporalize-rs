//! The request guards (utilize `guards.ts`). Every failure here is a caller
//! error, so non-retryable; database errors are not wrapped.

use ormize::model::Model;
use ormize::permission::Gates;
use serde_json::{Map, Value};

use crate::names::{ErrorType, Failure};

/// `and` / `or` / `not`, any case.
fn logical(key: &str) -> bool {
    matches!(key.to_ascii_lowercase().as_str(), "and" | "or" | "not")
}

/// Operators taking one value of the field's type.
pub const FILTER_VALUE_OPERATORS: &[&str] = &[
    "eq",
    "ne",
    "gt",
    "gte",
    "lte",
    "lt",
    "not",
    "is",
    "like",
    "notLike",
    "iLike",
    "notILike",
    "startsWith",
    "endsWith",
    "substring",
];

/// Pattern operators, only with [`crate::Options::regex_operators`].
pub const FILTER_REGEX_OPERATORS: &[&str] = &["regexp", "notRegexp", "iRegexp", "notIRegexp"];

/// Operators taking a list.
pub const FILTER_LIST_OPERATORS: &[&str] = &[
    "in",
    "notIn",
    "contains",
    "contained",
    "between",
    "notBetween",
    "overlap",
    "adjacent",
    "strictLeft",
    "strictRight",
    "noExtendRight",
    "noExtendLeft",
];

const QUANTIFIERS: &[&str] = &["some", "none", "every", "is", "isNot"];
const THROUGH_SCOPE_KEY: &str = "__throughScope";

fn denied(message: impl Into<String>) -> Failure {
    Failure::caller(ErrorType::Forbidden, message)
}

fn invalid(message: impl Into<String>) -> Failure {
    Failure::caller(ErrorType::Validation, message)
}

/// The caller's context: present, an object, and without `transaction`
/// (a caller must not opt out of transaction management).
pub fn require_context(context: &Value) -> Result<&Map<String, Value>, Failure> {
    let Some(o) = context.as_object() else {
        return Err(Failure::caller(
            ErrorType::ContextMissing,
            "temporalize: every call requires a 'context' object identifying the caller (e.g. { userId, role })",
        ));
    };
    if o.contains_key("transaction") {
        return Err(invalid("temporalize: 'context.transaction' is not allowed"));
    }
    Ok(o)
}

fn as_count(v: Option<&Value>, what: &str, min: u64) -> Result<Option<u64>, Failure> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_u64() {
            Some(n) if n >= min => Ok(Some(n)),
            _ => Err(invalid(format!(
                "temporalize: '{what}' must be a {} integer",
                if min == 0 { "non-negative" } else { "positive" }
            ))),
        },
    }
}

/// `limit` > 0, `offset` ≥ 0.
pub fn pagination(
    limit: Option<&Value>,
    offset: Option<&Value>,
) -> Result<(Option<u64>, Option<u64>), Failure> {
    Ok((as_count(limit, "limit", 1)?, as_count(offset, "offset", 0)?))
}

pub fn writable(read_only: bool) -> Result<(), Failure> {
    if read_only {
        return Err(denied("temporalize: Writes are disabled (read-only)"));
    }
    Ok(())
}

/// An empty `where` on a bulk update / delete matches every row: refuse it
/// unless the caller passed `all: true`.
pub fn scoped_mutation(where_: Option<&Value>, all: bool) -> Result<(), Failure> {
    let has_filter = where_
        .and_then(Value::as_object)
        .is_some_and(|o| !o.is_empty());
    if !has_filter && !all {
        return Err(Failure::caller(
            ErrorType::UnscopedMutation,
            "temporalize: A filter is required for a bulk update/delete. Pass all: true to intentionally affect every row.",
        ));
    }
    Ok(())
}

fn is_quantifier(v: &Value) -> bool {
    let Some(o) = v.as_object() else {
        return false;
    };
    if o.is_empty() || o.len() > 2 {
        return false;
    }
    let qs: Vec<&String> = o
        .keys()
        .filter(|k| QUANTIFIERS.contains(&k.as_str()))
        .collect();
    if qs.len() != 1 {
        return false;
    }
    if o.keys().any(|k| k != qs[0] && k != THROUGH_SCOPE_KEY) {
        return false;
    }
    o[qs[0].as_str()].is_object()
}

fn operators(value: &Value, field: &str, regex: bool) -> Result<(), Failure> {
    match value {
        Value::Array(a) => a.iter().try_for_each(|v| operators(v, field, regex)),
        Value::Object(o) => {
            for (op, v) in o {
                let allowed = FILTER_VALUE_OPERATORS.contains(&op.as_str())
                    || FILTER_LIST_OPERATORS.contains(&op.as_str())
                    || (regex && FILTER_REGEX_OPERATORS.contains(&op.as_str()));
                if !allowed {
                    return Err(denied(format!(
                        "temporalize: Unknown or not permitted filter operator '{op}' on '{field}'"
                    )));
                }
                operators(v, field, regex)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Every field a caller filters on is a real, permitted field, and every
/// operator is a filter operator (otherwise a row count is an oracle for a
/// column the caller may not read). Runs on the caller's `where` only,
/// before any scope is merged in: a scope may filter on hidden fields.
pub fn filter_allowed(
    gates: Gates<'_>,
    m: &Model,
    where_: Option<&Value>,
    regex: bool,
) -> Result<(), Failure> {
    let Some(clause) = where_.and_then(Value::as_object) else {
        return Ok(());
    };
    for (key, v) in clause {
        if logical(key) {
            match v {
                Value::Array(a) => a
                    .iter()
                    .try_for_each(|c| filter_allowed(gates, m, Some(c), regex))?,
                other => filter_allowed(gates, m, Some(other), regex)?,
            }
            continue;
        }
        if is_quantifier(v) {
            return Err(denied(format!(
                "temporalize: Relationship quantifier filters are not allowed in client-supplied where clauses (key '{key}')"
            )));
        }
        let custom = m.definition.where_operators.contains_key(key)
            || m.methods.where_operators.contains_key(key);
        let field = m.fields.contains_key(key)
            && gates.field_exposed(&m.definition.ignore_fields, &m.name, key);
        if !field && !custom {
            return Err(denied(format!(
                "temporalize: Unknown or not permitted filter field '{key}'"
            )));
        }
        if !custom {
            operators(v, key, regex)?;
        }
    }
    Ok(())
}

/// Every `orderBy` field is a real, permitted field. Returns `(field,
/// descending)` pairs.
pub fn order_allowed(
    gates: Gates<'_>,
    m: &Model,
    order: Option<&[crate::names::SortEntry]>,
) -> Result<Vec<(String, bool)>, Failure> {
    let mut out = Vec::new();
    for e in order.unwrap_or_default() {
        let (field, dir) = match e {
            crate::names::SortEntry::Field(f) => (f.as_str(), "ASC"),
            crate::names::SortEntry::Directed(f, d) => (f.as_str(), d.as_str()),
        };
        if !m.fields.contains_key(field)
            || !gates.field_exposed(&m.definition.ignore_fields, &m.name, field)
        {
            return Err(denied(format!(
                "temporalize: Unknown or not permitted order field '{field}'"
            )));
        }
        let desc = match dir.to_ascii_uppercase().as_str() {
            "ASC" => false,
            "DESC" => true,
            _ => {
                return Err(invalid(format!(
                    "temporalize: order direction must be ASC or DESC, not '{dir}'"
                )))
            }
        };
        out.push((field.to_string(), desc));
    }
    Ok(out)
}

/// Every key a create / update writes is a field the role may write, or a
/// relationship it may reach (whose verbs the writer then scopes).
pub fn input_allowed(
    gates: Gates<'_>,
    m: &Model,
    input: &Map<String, Value>,
    update: bool,
) -> Result<(), Failure> {
    for key in input.keys() {
        if let Some(a) = m.associations.get(key) {
            if !gates.relationship(&m.name, key, &a.target) {
                return Err(denied(format!(
                    "temporalize: relationship '{key}' not allowed for {}",
                    m.name
                )));
            }
            continue;
        }
        if !m.fields.contains_key(key) {
            return Err(invalid(format!(
                "temporalize: unknown field '{key}' for {}",
                m.name
            )));
        }
        if !gates.field_exposed(&m.definition.ignore_fields, &m.name, key)
            || !gates.input_field(&m.name, key, update)
        {
            return Err(denied(format!(
                "temporalize: field '{key}' may not be written on {}",
                m.name
            )));
        }
    }
    Ok(())
}

/// Strip everything the role may not read from a row.
pub fn project(gates: Gates<'_>, m: &Model, row: Map<String, Value>) -> Map<String, Value> {
    row.into_iter()
        .filter(|(k, _)| {
            if m.fields.contains_key(k) {
                gates.field_exposed(&m.definition.ignore_fields, &m.name, k)
            } else if let Some(a) = m.associations.get(k) {
                gates.relationship(&m.name, k, &a.target)
            } else {
                false
            }
        })
        .collect()
}
