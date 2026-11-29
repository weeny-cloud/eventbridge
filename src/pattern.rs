use serde_json::{Map, Value};

type Object = Map<String, Value>;

pub fn validate(pattern: &Value) -> Result<(), &'static str> {
    let object = pattern
        .as_object()
        .ok_or("EventPattern must be an object")?;
    validate_object(object, 0, &mut 0)
}

fn validate_object(object: &Object, depth: usize, nodes: &mut usize) -> Result<(), &'static str> {
    if depth > 32 || object.is_empty() {
        return Err("Pattern objects must be nonempty and at most 32 levels deep");
    }
    for (key, value) in object {
        *nodes += 1;
        if *nodes > 512 {
            return Err("EventPattern has too many expressions");
        }
        if key == "$or" {
            let branches = value
                .as_array()
                .filter(|v| v.len() >= 2)
                .ok_or("$or requires at least two object branches")?;
            for branch in branches {
                validate_object(
                    branch.as_object().ok_or("$or branches must be objects")?,
                    depth + 1,
                    nodes,
                )?;
            }
        } else if key.starts_with('$') || key.contains('.') || key.is_empty() {
            return Err("Unsupported pattern field name");
        } else if let Some(nested) = value.as_object() {
            validate_object(nested, depth + 1, nodes)?;
        } else {
            let alternatives = value
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or("Pattern leaves must be nonempty arrays")?;
            for term in alternatives {
                validate_term(term)?;
            }
        }
    }
    Ok(())
}

fn validate_term(value: &Value) -> Result<(), &'static str> {
    if scalar(value) {
        return Ok(());
    }
    let object = value
        .as_object()
        .filter(|v| v.len() == 1)
        .ok_or("Expected a scalar or a single pattern operator")?;
    let (op, operand) = object.iter().next().expect("single operator");
    let valid = match op.as_str() {
        "prefix" | "suffix" | "equals-ignore-case" => operand.is_string(),
        "exists" => operand.is_boolean(),
        "anything-but" => {
            negatable(operand)
                || operand.as_array().is_some_and(|v| {
                    !v.is_empty()
                        && v.iter()
                            .all(|term| negatable(term) && term.is_string() == v[0].is_string())
                })
        }
        "numeric" => operand.as_array().is_some_and(|v| {
            matches!(v.len(), 2 | 4)
                && v.as_chunks::<2>().0.iter().all(|pair| {
                    matches!(pair[0].as_str(), Some("=" | "<" | "<=" | ">" | ">="))
                        && pair[1].as_f64().is_some_and(|n| n.abs() <= 5e9)
                })
        }),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err("Unsupported pattern operator or invalid operand")
    }
}

fn scalar(value: &Value) -> bool {
    !value.is_object() && !value.is_array()
}

fn negatable(value: &Value) -> bool {
    value.is_string() || value.is_number()
}

pub fn matches(pattern: &Value, event: &Value) -> bool {
    pattern
        .as_object()
        .is_some_and(|p| matches_object(p, event))
}

fn matches_object(pattern: &Object, event: &Value) -> bool {
    if let Some(items) = event.as_array() {
        return items.iter().any(|item| matches_object(pattern, item));
    }
    let Some(event) = event.as_object() else {
        return false;
    };
    matches_fields(pattern, event)
}

fn matches_fields(pattern: &Object, event: &Object) -> bool {
    pattern.iter().all(|(key, expected)| {
        if key == "$or" {
            return expected
                .as_array()
                .into_iter()
                .flatten()
                .any(|branch| branch.as_object().is_some_and(|p| matches_fields(p, event)));
        }
        let actual = event.get(key);
        if let Some(nested) = expected.as_object() {
            return actual.is_some_and(|value| matches_object(nested, value));
        }
        expected
            .as_array()
            .into_iter()
            .flatten()
            .any(|term| matches_term(term, actual))
    })
}

fn matches_term(term: &Value, actual: Option<&Value>) -> bool {
    if let Some(exists) = term.get("exists").and_then(Value::as_bool) {
        return actual.is_some() == exists;
    }
    let Some(value) = actual else { return false };
    if let Some(items) = value.as_array() {
        return items.iter().any(|item| matches_term(term, Some(item)));
    }
    if scalar(term) {
        return term == value;
    }
    if !scalar(value) {
        return false;
    }
    let Some((op, operand)) = term.as_object().and_then(|v| v.iter().next()) else {
        return false;
    };
    match op.as_str() {
        "prefix" => value
            .as_str()
            .zip(operand.as_str())
            .is_some_and(|(v, p)| v.starts_with(p)),
        "suffix" => value
            .as_str()
            .zip(operand.as_str())
            .is_some_and(|(v, p)| v.ends_with(p)),
        "equals-ignore-case" => value
            .as_str()
            .zip(operand.as_str())
            .is_some_and(|(v, p)| v.eq_ignore_ascii_case(p)),
        "anything-but" => operand
            .as_array()
            .map_or(value != operand, |items| !items.contains(value)),
        "numeric" => value.as_f64().filter(|n| n.abs() <= 5e9).is_some_and(|n| {
            operand.as_array().is_some_and(|items| {
                items.as_chunks::<2>().0.iter().all(|parts| {
                    let Some(bound) = parts[1].as_f64() else {
                        return false;
                    };
                    match parts[0].as_str() {
                        Some("=") => n == bound,
                        Some("<") => n < bound,
                        Some("<=") => n <= bound,
                        Some(">") => n > bound,
                        Some(">=") => n >= bound,
                        _ => false,
                    }
                })
            })
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_str, json};

    #[test]
    fn nested_patterns_and_numeric_encodings() {
        let pattern = json!({"source":["billing"],"detail":{"items":{"paid":[true],"type":[{"prefix":"receipt"}]},"missing":[{"exists":false}],"total":[{"numeric":[">=",10,"<",20]}]}});
        validate(&pattern).unwrap();
        assert!(matches(
            &pattern,
            &json!({"source":"billing","detail":{"items":[{"paid":true,"type":"receipt.email"}],"total":10}})
        ));
        assert!(!matches(
            &pattern,
            &json!({"source":"billing","detail":{"items":[{"paid":true},{"type":"receipt.email"}],"total":10}})
        ));
        assert!(!matches(
            &from_str(r#"{"x":[300.0]}"#).unwrap(),
            &json!({"x":300})
        ));
        assert!(validate(&json!({"x":[{"wildcard":"*"}]})).is_err());
    }
}
