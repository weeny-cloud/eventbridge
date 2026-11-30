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
        } else if key
            .split('.')
            .any(|part| part.starts_with('$') || part.is_empty())
        {
            return Err("Unsupported pattern field name");
        } else if depth + key.bytes().filter(|b| *b == b'.').count() > 32 {
            return Err("EventPattern has too many path segments");
        } else if let Some(nested) = value.as_object() {
            validate_object(nested, depth + key.split('.').count(), nodes)?;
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
        "prefix" | "suffix" => operand.is_string() || case_operand(operand).is_some(),
        "equals-ignore-case" => operand.is_string(),
        "wildcard" => operand.as_str().and_then(wildcard_parts).is_some(),
        "cidr" => operand
            .as_str()
            .is_some_and(|s| s.parse::<ipnet::IpNet>().is_ok()),
        "exists" => operand.is_boolean(),
        "anything-but" => {
            negated_filter(operand).is_some()
                || negatable(operand)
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

fn case_operand(value: &Value) -> Option<&str> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    obj.get("equals-ignore-case")?.as_str()
}

// Split only at unescaped stars. Anchoring both end segments prevents a
// suffix from consuming bytes already used by the prefix or an earlier part.
fn wildcard_parts(pattern: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut literal = String::new();
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '*' => {
                if chars.peek() == Some(&'*') {
                    return None;
                }
                parts.push(std::mem::take(&mut literal));
            }
            '\\' => match chars.next()? {
                escaped @ ('*' | '\\') => literal.push(escaped),
                _ => return None,
            },
            c => literal.push(c),
        }
    }
    parts.push(literal);
    Some(parts)
}

fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let Some(parts) = wildcard_parts(pattern) else {
        return false;
    };
    let (first, rest) = parts.split_first().expect("one or more parts");
    let Some((last, middle)) = rest.split_last() else {
        return first == text;
    };
    let Some(mut remaining) = text.strip_prefix(first).and_then(|s| s.strip_suffix(last)) else {
        return false;
    };
    for part in middle {
        let Some((_, suffix)) = remaining.split_once(part.as_str()) else {
            return false;
        };
        remaining = suffix;
    }
    true
}

fn string_matches(op: &str, operand: &str, value: &str) -> bool {
    match op {
        "prefix" => value.starts_with(operand),
        "suffix" => value.ends_with(operand),
        "equals-ignore-case" => value.eq_ignore_ascii_case(operand),
        "wildcard" => wildcard_matches(operand, value),
        _ => false,
    }
}

fn negated_filter(operand: &Value) -> Option<(&str, &Value)> {
    let obj = operand.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let (op, args) = obj.iter().next()?;
    if !matches!(
        op.as_str(),
        "prefix" | "suffix" | "equals-ignore-case" | "wildcard"
    ) {
        return None;
    }
    let valid = |arg: &Value| {
        arg.as_str()
            .is_some_and(|s| op != "wildcard" || wildcard_parts(s).is_some())
    };
    let ok = match args.as_array() {
        Some(items) => !items.is_empty() && items.iter().all(valid),
        None => valid(args),
    };
    ok.then_some((op, args))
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
    match_object_clauses(
        pattern.iter().map(|(key, value)| (key.as_str(), value)),
        event,
    )
}

fn match_object_clauses<'a>(
    clauses: impl Iterator<Item = (&'a str, &'a Value)> + Clone,
    event: &Object,
) -> bool {
    if !event.keys().any(|key| key.contains('.')) {
        return match_clauses(clauses, event);
    }
    let mut expanded = event.clone();
    for (key, value) in event.iter().filter(|(key, _)| key.contains('.')) {
        if key.split('.').count() <= 33 {
            insert_dotted(&mut expanded, key, value);
        }
    }
    match_clauses(clauses, &expanded)
}

fn insert_dotted(event: &mut Object, key: &str, value: &Value) {
    let Some((head, tail)) = key.split_once('.') else {
        event.entry(key).or_insert_with(|| value.clone());
        return;
    };
    if let Some(child) = event
        .entry(head)
        .or_insert_with(|| Value::Object(Object::new()))
        .as_object_mut()
    {
        insert_dotted(child, tail, value);
    }
}

fn match_clauses<'a>(
    clauses: impl Iterator<Item = (&'a str, &'a Value)> + Clone,
    event: &Object,
) -> bool {
    if clauses.clone().any(|(key, _)| key.contains('.')) {
        let mut fields = std::collections::BTreeMap::<_, Vec<_>>::new();
        for (key, expected) in clauses {
            if key == "$or" {
                if !match_clause(key, expected, event) {
                    return false;
                }
            } else if let Some((head, tail)) = key.split_once('.') {
                fields.entry(head).or_default().push((tail, expected));
            } else if let Some(object) = expected.as_object() {
                fields
                    .entry(key)
                    .or_default()
                    .extend(object.iter().map(|(key, value)| (key.as_str(), value)));
            } else if !match_clause(key, expected, event) {
                return false;
            }
        }
        return fields.into_iter().all(|(key, clauses)| {
            event.get(key).map_or_else(
                || match_clauses(clauses.iter().copied(), &Object::new()),
                |value| match_child(&clauses, value),
            )
        });
    }
    let mut clauses = clauses;
    clauses.all(|(key, expected)| match_clause(key, expected, event))
}

fn match_child(clauses: &[(&str, &Value)], actual: &Value) -> bool {
    match actual {
        Value::Array(items) => items.iter().any(|item| match_child(clauses, item)),
        Value::Object(object) => match_object_clauses(clauses.iter().copied(), object),
        _ => false,
    }
}

fn match_clause(key: &str, expected: &Value, event: &Object) -> bool {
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
}

fn matches_term(term: &Value, actual: Option<&Value>) -> bool {
    if let Some(exists) = term.get("exists").and_then(Value::as_bool) {
        let present = actual.is_some_and(|value| match value {
            Value::Object(_) => false,
            Value::Array(items) => !items.is_empty(),
            _ => true,
        });
        return present == exists;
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
        "prefix" | "suffix" if operand.is_object() => value
            .as_str()
            .zip(case_operand(operand))
            .is_some_and(|(v, p)| {
                let span = if op == "prefix" {
                    v.get(..p.len())
                } else {
                    v.len().checked_sub(p.len()).and_then(|i| v.get(i..))
                };
                span.is_some_and(|s| s.eq_ignore_ascii_case(p))
            }),
        "prefix" | "suffix" | "equals-ignore-case" | "wildcard" => value
            .as_str()
            .zip(operand.as_str())
            .is_some_and(|(v, p)| string_matches(op, p, v)),
        "cidr" => operand
            .as_str()
            .and_then(|s| s.parse::<ipnet::IpNet>().ok())
            .zip(
                value
                    .as_str()
                    .and_then(|s| s.parse::<std::net::IpAddr>().ok()),
            )
            .is_some_and(|(net, addr)| net.contains(&addr)),
        "anything-but" if operand.is_object() => {
            negated_filter(operand).is_some_and(|(op, args)| {
                value.as_str().is_some_and(|v| {
                    let test = |arg: &Value| arg.as_str().is_some_and(|p| string_matches(op, p, v));
                    !args
                        .as_array()
                        .map_or_else(|| test(args), |items| items.iter().any(test))
                })
            })
        }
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
    fn dotted_keys_follow_the_recorded_aws_verdicts() {
        let x = json!({"detail":{"a":{"b":"x"}}});
        let y = json!({"detail":{"a":{"b":"y"}}});
        let dotted = json!({"detail":{"a.b":["x"]}});
        let array = json!({"detail":{"a":{"b":["z","x"]}}});
        let literal = json!({"detail":{"a.b":"x"}});
        let cases = [
            (dotted.clone(), x.clone(), true),
            (dotted.clone(), literal.clone(), true),
            (dotted.clone(), y, false),
            (dotted, array, true),
            (json!({"detail.a":["x"]}), json!({"detail":{"a":"x"}}), true),
            (
                json!({"detail.a":["x"]}),
                json!({"detail":{"a":"y"}}),
                false,
            ),
            (
                json!({"detail":{"a.b":["x"],"a":{"b":["y"]}}}),
                x.clone(),
                false,
            ),
            (json!({"detail":{"a.b":["x"],"a":{"b":["x"]}}}), x, true),
            (json!({"detail":{"a":{"b":["x"]}}}), literal, true),
            (
                json!({"detail.a.b":["x"],"detail.a.c":["y"]}),
                json!({"detail":{"a":[{"b":"x"},{"c":"y"}]}}),
                false,
            ),
        ];
        for (pattern, event, expected) in cases {
            validate(&pattern).unwrap();
            assert_eq!(
                matches(&pattern, &event),
                expected,
                "{pattern} against {event}"
            );
        }
    }

    #[test]
    fn exists_uses_only_present_leaves() {
        for (detail, present) in [
            (json!({}), false),
            (json!({"items":{}}), false),
            (json!({"items":{"k":"v"}}), false),
            (json!({"items":[]}), false),
            (json!({"items":[1]}), true),
            (json!({"items":null}), true),
        ] {
            for exists in [true, false] {
                let pattern = json!({"detail":{"items":[{"exists":exists}]}});
                assert_eq!(
                    matches(&pattern, &json!({"detail":detail})),
                    present == exists
                );
            }
        }
    }

    #[test]
    fn aws_string_and_address_filters() {
        for (term, yes, no) in [
            (
                json!({"wildcard":r"docs/*/v\*.json"}),
                "docs/sub/v*.json",
                "docs/sub/v1.json",
            ),
            (json!({"wildcard":"aba*aba"}), "abaaba", "ababa"),
            (
                json!({"prefix":{"equals-ignore-case":"evt"}}),
                "EvT.paid",
                "xevt",
            ),
            (
                json!({"suffix":{"equals-ignore-case":"EVT"}}),
                "x.eVt",
                "event",
            ),
            (
                json!({"anything-but":{"wildcard":["test*","*draft"]}}),
                "paid",
                "mydraft",
            ),
            (json!({"cidr":"10.1.0.0/16"}), "10.1.255.255", "10.2.0.0"),
            (json!({"cidr":"2001:db8::/32"}), "2001:db8::1", "10.0.0.1"),
        ] {
            let pattern = json!({"detail":{"field":[term]}});
            validate(&pattern).unwrap();
            assert!(matches(&pattern, &json!({"detail":{"field":yes}})));
            assert!(!matches(&pattern, &json!({"detail":{"field":no}})));
        }
        for term in [
            json!({"wildcard":r"bad\q"}),
            json!({"wildcard":"a**b"}),
            json!({"cidr":"10.0.0.0/33"}),
        ] {
            assert!(validate(&json!({"field":[term]})).is_err());
        }
    }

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
        assert!(validate(&json!({"x":[{"wildcard":"**"}]})).is_err());
    }
}
