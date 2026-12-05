//! A transform's params, checked against the `args` its
//! `expose.instanceMethods.mutations` entry declares (utilize
//! `coerceTransformParams`, which holds them as gqlize's `apply` input type
//! does), so a transform sees the same params whichever surface ran it.
//!
//! The declared types are GraphQL type strings (`"Int!"`, `"[String]"`).
//! The built-in scalars (`Int`, `Float`, `String`, `Boolean`, `ID`) are
//! coerced as GraphQL coerces variables; any other named type (a custom
//! scalar, an enum, an input object) is not known here and passes as given;
//! a model type is not an input type and is refused.

use ormize::definition::{ExposedMethod, MethodType};
use serde_json::{Map, Value};

enum Ty<'a> {
    NonNull(Box<Ty<'a>>),
    List(Box<Ty<'a>>),
    Named(&'a str),
}

fn parse(s: &str) -> Option<Ty<'_>> {
    let s = s.trim();
    if let Some(inner) = s.strip_suffix('!') {
        return Some(Ty::NonNull(Box::new(parse(inner)?)));
    }
    if let Some(inner) = s.strip_prefix('[') {
        return Some(Ty::List(Box::new(parse(inner.strip_suffix(']')?)?)));
    }
    let named = !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    named.then_some(Ty::Named(s))
}

fn fail(path: &str, message: &str) -> String {
    format!("{path}: {message}")
}

fn coerce_value(ty: &Ty<'_>, value: Value, path: &str) -> Result<Value, String> {
    match ty {
        Ty::NonNull(inner) => {
            if value.is_null() {
                return Err(fail(path, "must not be null"));
            }
            coerce_value(inner, value, path)
        }
        Ty::List(inner) => match value {
            Value::Null => Ok(Value::Null),
            Value::Array(items) => items
                .into_iter()
                .enumerate()
                .map(|(i, v)| coerce_value(inner, v, &format!("{path}[{i}]")))
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            // a single value where a list is declared is a list of one
            one => Ok(Value::Array(vec![coerce_value(
                inner,
                one,
                &format!("{path}[0]"),
            )?])),
        },
        Ty::Named(name) => {
            if value.is_null() {
                return Ok(Value::Null);
            }
            let ok = match *name {
                "Int" => value.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
                "Float" => value.is_number(),
                "String" => value.is_string(),
                "Boolean" => value.is_boolean(),
                "ID" => {
                    if let Some(n) = value.as_i64() {
                        return Ok(Value::String(n.to_string()));
                    }
                    value.is_string()
                }
                // a custom scalar, an enum or an input object: not known here
                _ => true,
            };
            if ok {
                Ok(value)
            } else {
                Err(fail(path, &format!("not a valid {name}")))
            }
        }
    }
}

/// The params `name` runs with, checked against `method.args`, or why they
/// were refused (`"<name>.<arg>: <reason>"`).
///
/// - `null` and `false` mean "not asked for" and come back as given.
/// - A transform with no `args` takes `true` (`{}` is read as `true`);
///   anything else is refused.
/// - A transform with `args` takes an object of them (`true` is read as
///   `{}`). Unknown keys are refused, a non-null (`!`) arg is required, and
///   every value is coerced by its declared type.
pub fn coerce_transform_params(
    method: &ExposedMethod,
    params: Value,
    name: &str,
) -> Result<Value, String> {
    if matches!(params, Value::Null | Value::Bool(false)) {
        return Ok(params);
    }
    if method.args.is_empty() {
        let empty = params.as_object().is_some_and(Map::is_empty);
        if params == Value::Bool(true) || empty {
            return Ok(Value::Bool(true));
        }
        return Err(fail(name, "takes no arguments"));
    }
    let given = match params {
        Value::Bool(true) => Map::new(),
        Value::Object(o) => o,
        _ => return Err(fail(name, "expected an object")),
    };
    if let Some(key) = given
        .iter()
        .find(|(k, v)| !v.is_null() && !method.args.contains_key(*k))
        .map(|(k, _)| k)
    {
        return Err(fail(name, &format!("unknown argument \"{key}\"")));
    }
    let mut out = Map::new();
    for (arg, decl) in &method.args {
        let path = format!("{name}.{arg}");
        let ty = match &decl.type_ {
            MethodType::Gql(g) => {
                parse(&g.sdl).ok_or_else(|| fail(&path, "has no input type to check it against"))?
            }
            MethodType::Model(_) => {
                return Err(fail(&path, "has no input type to check it against"));
            }
        };
        match given.get(arg) {
            None => {
                if matches!(ty, Ty::NonNull(_)) {
                    return Err(fail(&path, "is required"));
                }
            }
            Some(v) => {
                out.insert(arg.clone(), coerce_value(&ty, v.clone(), &path)?);
            }
        }
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ormize::definition::MethodArg;
    use serde_json::json;

    fn method(args: &[(&str, &str)]) -> ExposedMethod {
        let mut m = ExposedMethod::default();
        for (n, t) in args {
            m.args.insert(
                n.to_string(),
                MethodArg {
                    type_: MethodType::gql(t),
                    description: None,
                },
            );
        }
        m
    }

    #[test]
    fn no_args_takes_true_only() {
        let m = method(&[]);
        assert_eq!(
            coerce_transform_params(&m, json!(true), "f"),
            Ok(json!(true))
        );
        assert_eq!(coerce_transform_params(&m, json!({}), "f"), Ok(json!(true)));
        assert_eq!(
            coerce_transform_params(&m, json!(null), "f"),
            Ok(json!(null))
        );
        assert_eq!(
            coerce_transform_params(&m, json!({"x": 1}), "f"),
            Err("f: takes no arguments".into())
        );
    }

    #[test]
    fn args_are_checked_and_coerced() {
        let m = method(&[
            ("by", "Int!"),
            ("tags", "[String]"),
            ("ref", "ID"),
            ("mood", "Mood"),
        ]);
        assert_eq!(
            coerce_transform_params(
                &m,
                json!({"by": 2, "tags": "a", "ref": 7, "mood": "HAPPY"}),
                "f"
            ),
            Ok(json!({"by": 2, "tags": ["a"], "ref": "7", "mood": "HAPPY"}))
        );
        assert_eq!(
            coerce_transform_params(&m, json!(true), "f"),
            Err("f.by: is required".into())
        );
        assert_eq!(
            coerce_transform_params(&m, json!({"by": "2"}), "f"),
            Err("f.by: not a valid Int".into())
        );
        assert_eq!(
            coerce_transform_params(&m, json!({"by": 1, "nope": 1}), "f"),
            Err("f: unknown argument \"nope\"".into())
        );
        assert_eq!(
            coerce_transform_params(&m, json!({"by": null}), "f"),
            Err("f.by: must not be null".into())
        );
        assert_eq!(
            coerce_transform_params(&m, json!([1]), "f"),
            Err("f: expected an object".into())
        );
        assert_eq!(
            coerce_transform_params(&m, json!({"by": 1, "tags": [1]}), "f"),
            Err("f.tags[0]: not a valid String".into())
        );
    }
}
