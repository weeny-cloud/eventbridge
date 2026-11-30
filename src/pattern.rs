use serde_json::{Map, Value};
use std::borrow::Cow;

type Object = Map<String, Value>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MatchMode {
    Legacy,
    Aws,
    AwsNumeric,
}

impl MatchMode {
    pub fn uses_aws_paths(self) -> bool {
        self != Self::Legacy
    }
}

pub fn validate(pattern: &Value) -> Result<(), Cow<'static, str>> {
    let object = pattern
        .as_object()
        .ok_or("EventPattern must be an object")?;
    validate_object(object, 0, &mut 0)?;
    if alternatives(object) > 1000 {
        return Err("$or may produce at most 1000 pattern combinations".into());
    }
    Ok(())
}

fn alternatives(object: &Object) -> usize {
    object.iter().fold(1usize, |count, (key, value)| {
        let branches = if key == "$or" {
            value
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_object)
                .fold(0usize, |total, branch| {
                    total.saturating_add(alternatives(branch))
                })
        } else {
            value.as_object().map_or(1, alternatives)
        };
        count.saturating_mul(branches)
    })
}

fn validate_object(
    object: &Object,
    depth: usize,
    nodes: &mut usize,
) -> Result<(), Cow<'static, str>> {
    if depth > 32 || object.is_empty() {
        return Err("Pattern objects must be nonempty and at most 32 levels deep".into());
    }
    for (key, value) in object {
        *nodes += 1;
        if *nodes > 512 {
            return Err("EventPattern has too many expressions".into());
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
            return Err("Unsupported pattern field name".into());
        } else if depth + key.bytes().filter(|b| *b == b'.').count() > 32 {
            return Err("EventPattern has too many path segments".into());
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

fn validate_term(value: &Value) -> Result<(), Cow<'static, str>> {
    if scalar(value) {
        return Ok(());
    }
    let object = value
        .as_object()
        .filter(|v| v.len() == 1)
        .ok_or("Expected a scalar or a single pattern operator")?;
    let (op, operand) = object.iter().next().expect("single operator");
    let numeric_operands = match op.as_str() {
        "numeric" => operand.as_array().map(Vec::as_slice).unwrap_or_default(),
        "anything-but" => operand
            .as_array()
            .map_or(std::slice::from_ref(operand), Vec::as_slice),
        _ => &[],
    };
    for operand in numeric_operands.iter().filter_map(Value::as_number) {
        if comparable_number(operand).is_none() {
            return Err(format!(
                "Event pattern is not valid. Reason: Cannot compare number : {operand}"
            )
            .into());
        }
    }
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
                        && pair[1].is_number()
                })
        }),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err("Unsupported pattern operator or invalid operand".into())
    }
}

fn comparable_number(number: &serde_json::Number) -> Option<f64> {
    let rounded = number.as_f64()?;
    // Small integer spellings round-trip exactly without decimal normalization.
    if number
        .as_i64()
        .is_some_and(|n| n.unsigned_abs() <= (1 << 53))
    {
        return Some(rounded);
    }
    // Compare decimal values so exponent notation and trailing zeros are equivalent.
    // Reject a value whose significant digits would be lost by binary64 rounding.
    let original = decimal_parts(number.as_str())?;
    let round_trip = decimal_parts(&format!("{rounded:e}"))?;
    (original == round_trip).then_some(rounded)
}

fn decimal_parts(text: &str) -> Option<(bool, String, i64)> {
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (coefficient, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((coefficient, exponent)) => (coefficient, exponent.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let fractional = coefficient
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits = coefficient.replace('.', "");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some((false, "0".into(), 0));
    }
    let significant = digits.trim_end_matches('0');
    let exponent = exponent
        .checked_sub(fractional as i64)?
        .checked_add((digits.len() - significant.len()) as i64)?;
    Some((negative, significant.into(), exponent))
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
    let mut prepared = event.clone();
    prepare(&mut prepared);
    matches_prepared(pattern, &prepared, MatchMode::AwsNumeric)
}

pub fn prepare(event: &mut Value) {
    prepare_paths(event, 128);
}

fn prepare_paths(event: &mut Value, remaining: usize) {
    if remaining == 0 {
        return;
    }
    match event {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| prepare_paths(item, remaining - 1)),
        Value::Object(object) => {
            object
                .values_mut()
                .for_each(|value| prepare_paths(value, remaining - 1));
            let dotted = object
                .keys()
                .filter(|key| key.contains('.'))
                .cloned()
                .collect::<Vec<_>>();
            for key in dotted {
                let segments = key.split('.').count();
                if segments <= remaining.min(33)
                    && let Some(value) = object.remove(&key)
                {
                    insert_dotted(object, &key, value);
                }
            }
        }
        _ => {}
    }
}

pub fn matches_prepared(pattern: &Value, event: &Value, mode: MatchMode) -> bool {
    pattern.as_object().is_some_and(|p| {
        if mode.uses_aws_paths() {
            matches_object(p, event, mode)
        } else {
            legacy_object(p, event)
        }
    })
}

// Commands recorded before the matcher change must produce the original
// delivery and archive rows when a voter replays its old Raft suffix.
fn legacy_object(pattern: &Object, event: &Value) -> bool {
    if let Some(items) = event.as_array() {
        return items.iter().any(|item| legacy_object(pattern, item));
    }
    let Some(event) = event.as_object() else {
        return false;
    };
    legacy_fields(pattern, event)
}

fn legacy_fields(pattern: &Object, event: &Object) -> bool {
    pattern
        .iter()
        .all(|(key, expected)| legacy_clause(key, expected, event))
}

fn legacy_clause(key: &str, expected: &Value, event: &Object) -> bool {
    if key == "$or" {
        return expected
            .as_array()
            .into_iter()
            .flatten()
            .any(|branch| branch.as_object().is_some_and(|p| legacy_fields(p, event)));
    }
    let actual = event.get(key);
    if let Some(nested) = expected.as_object() {
        return actual.is_some_and(|value| legacy_object(nested, value));
    }
    expected
        .as_array()
        .into_iter()
        .flatten()
        .any(|term| matches_term(term, actual, MatchMode::Legacy))
}

fn matches_object(pattern: &Object, event: &Value, mode: MatchMode) -> bool {
    match event {
        Value::Array(items) if !items.is_empty() => {
            items.iter().any(|item| matches_object(pattern, item, mode))
        }
        Value::Object(event) => matches_fields(pattern, event, mode),
        _ => matches_fields(pattern, &Object::new(), mode),
    }
}

fn matches_fields(pattern: &Object, event: &Object, mode: MatchMode) -> bool {
    match_clauses(
        pattern.iter().map(|(key, value)| (key.as_str(), value)),
        event,
        mode,
    )
}

fn insert_dotted(event: &mut Object, key: &str, value: Value) {
    let (field, value) = if let Some((head, tail)) = key.split_once('.') {
        let mut nested = Object::new();
        insert_dotted(&mut nested, tail, value);
        (head, Value::Object(nested))
    } else {
        (key, value)
    };
    merge_alias(event, field.to_owned(), value);
}

fn merge_alias(event: &mut Object, key: String, alias: Value) {
    use serde_json::map::Entry;
    match event.entry(key) {
        Entry::Vacant(entry) => {
            entry.insert(alias);
        }
        Entry::Occupied(mut entry) => match (entry.get_mut(), alias) {
            (Value::Object(object), Value::Object(alias)) => {
                for (key, value) in alias {
                    merge_alias(object, key, value);
                }
            }
            (Value::Array(values), alias) => values.push(alias),
            (value, alias) => *value = Value::Array(vec![value.take(), alias]),
        },
    }
}

fn match_clauses<'a>(
    mut clauses: impl Iterator<Item = (&'a str, &'a Value)> + Clone,
    event: &Object,
    mode: MatchMode,
) -> bool {
    if clauses
        .clone()
        .any(|(key, _)| key.contains('.') || key == "$or")
    {
        return match_combined(&clauses.collect::<Vec<_>>(), event, &mut 2048, mode);
    }
    clauses.all(|(key, expected)| {
        let actual = event.get(key);
        if let Some(nested) = expected.as_object() {
            matches_object(nested, actual.unwrap_or(&Value::Null), mode)
        } else {
            match_leaf(expected, actual, mode)
        }
    })
}

fn match_combined(
    clauses: &[(&str, &Value)],
    event: &Object,
    branches_left: &mut usize,
    mode: MatchMode,
) -> bool {
    if let Some(index) = clauses.iter().position(|(key, _)| *key == "$or") {
        let mut combined = clauses.to_vec();
        let (_, branches) = combined.swap_remove(index);
        let size = combined.len();
        return branches
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .any(|branch| {
                if *branches_left == 0 {
                    return false;
                }
                *branches_left -= 1;
                combined.truncate(size);
                combined.extend(branch.iter().map(|(key, value)| (key.as_str(), value)));
                match_combined(&combined, event, branches_left, mode)
            });
    }
    let mut fields = std::collections::BTreeMap::<_, Vec<_>>::new();
    for &(key, expected) in clauses {
        if let Some((head, tail)) = key.split_once('.') {
            fields.entry(head).or_default().push((tail, expected));
        } else if let Some(object) = expected.as_object() {
            fields
                .entry(key)
                .or_default()
                .extend(object.iter().map(|(key, value)| (key.as_str(), value)));
        } else if !match_leaf(expected, event.get(key), mode) {
            return false;
        }
    }
    fields
        .into_iter()
        .all(|(key, clauses)| match_child(&clauses, event.get(key), mode))
}

fn match_child(clauses: &[(&str, &Value)], actual: Option<&Value>, mode: MatchMode) -> bool {
    match actual {
        Some(Value::Array(items)) if !items.is_empty() => items
            .iter()
            .any(|item| match_child(clauses, Some(item), mode)),
        Some(Value::Object(object)) => match_combined(clauses, object, &mut 2048, mode),
        _ => match_combined(clauses, &Object::new(), &mut 2048, mode),
    }
}

fn match_leaf(expected: &Value, actual: Option<&Value>, mode: MatchMode) -> bool {
    expected
        .as_array()
        .into_iter()
        .flatten()
        .any(|term| matches_term(term, actual, mode))
}

fn has_leaf(value: &Value) -> bool {
    match value {
        Value::Object(_) => false,
        Value::Array(items) => items.iter().any(has_leaf),
        _ => true,
    }
}

fn matches_term(term: &Value, actual: Option<&Value>, mode: MatchMode) -> bool {
    if let Some(exists) = term.get("exists").and_then(Value::as_bool) {
        let present = if mode.uses_aws_paths() {
            actual.is_some_and(has_leaf)
        } else {
            actual.is_some()
        };
        return present == exists;
    }
    let Some(value) = actual else { return false };
    if let Some(items) = value.as_array() {
        return items
            .iter()
            .any(|item| matches_term(term, Some(item), mode));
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
        "anything-but" => {
            let number = if mode == MatchMode::AwsNumeric {
                value.as_number().and_then(comparable_number)
            } else {
                None
            };
            let excluded = |item: &Value| {
                if mode == MatchMode::AwsNumeric
                    && let Some(bound) = item.as_number().and_then(comparable_number)
                {
                    return number == Some(bound);
                }
                // Earlier releases accepted exclusions that require an exact spelling match.
                item == value
            };
            !operand
                .as_array()
                .map_or_else(|| excluded(operand), |items| items.iter().any(excluded))
        }
        "numeric" => {
            let Some(items) = operand.as_array() else {
                return false;
            };
            let (pairs, _) = items.as_chunks::<2>();
            let numeric_value = |value: &Value| value.as_number().and_then(comparable_number);
            // Earlier releases accepted rounded bounds. Preserve those existing rules.
            let aws_numeric = mode == MatchMode::AwsNumeric
                && pairs.iter().all(|pair| numeric_value(&pair[1]).is_some());
            let number = if aws_numeric {
                value.as_number().and_then(comparable_number)
            } else {
                value.as_f64().filter(|n| n.abs() <= 5e9)
            };
            number.is_some_and(|n| {
                pairs.iter().all(|parts| {
                    // Representable bounds round to the same value in both modes.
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
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_str, json};

    #[test]
    fn dotted_aliases_keep_nested_values_and_respect_array_membership() {
        let event = json!({"detail": {"a": {"b": "nested"}, "a.b": "literal"}});
        for pattern in [
            json!({"detail": {"a": {"b": ["nested"]}}}),
            json!({"detail.a.b": ["literal"]}),
            json!({"detail": {"a": {"b": ["literal"]}}}),
        ] {
            assert!(matches(&pattern, &event));
        }
        assert!(matches(
            &json!({"a.b": ["literal"]}),
            &json!({"a": 1, "a.b": "literal"})
        ));
        let pattern = json!({"detail.items.a": [1], "$or": [
            {"detail": {"items": {"b": [2]}}}, {"source": ["unrelated"]}
        ]});
        assert!(!matches(
            &pattern,
            &json!({"detail": {"items": [{"a": 1}, {"b": 2}]}})
        ));
        assert!(matches(
            &pattern,
            &json!({"detail": {"items": [{"a": 1, "b": 2}]}})
        ));
        let oversized = json!({
            "detail.a": {"$or": (0..32).map(|n| json!({"x": [n]})).collect::<Vec<_>>()},
            "detail.b": {"$or": (0..32).map(|n| json!({"y": [n]})).collect::<Vec<_>>()}
        });
        assert!(validate(&oversized).is_err());
    }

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
    fn dotted_and_nested_exists_agree_when_ancestors_have_no_leaf() {
        for exists in [true, false] {
            let dotted = json!({"detail.order.customer":[{"exists":exists}]});
            let nested = json!({"detail":{"order":{"customer":[{"exists":exists}]}}});
            for event in [
                json!({"detail":{}}),
                json!({"detail":{"order":[]}}),
                json!({"detail":{"order":"text"}}),
                json!({"detail":{"order":[{}]}}),
            ] {
                assert_eq!(matches(&dotted, &event), !exists, "{event}");
                assert_eq!(matches(&nested, &event), !exists, "{event}");
            }
        }
    }

    #[test]
    fn exists_uses_only_present_leaves() {
        for (detail, present) in [
            (json!({}), false),
            (json!({"items":{}}), false),
            (json!({"items":{"k":"v"}}), false),
            (json!({"items":[]}), false),
            (json!({"items":[{"k":"v"}]}), false),
            (json!({"items":[[]]}), false),
            (json!({"items":[[],null]}), true),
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
    fn numeric_comparison_preserves_significant_digits() {
        let exact = from_str(r#"{"x":[{"numeric":["=",9007199254740994]}]}"#).unwrap();
        validate(&exact).unwrap();
        assert!(matches(&exact, &json!({"x":9007199254740994_u64})));
        assert!(!matches(&exact, &json!({"x":9007199254740993_u64})));
        let range = from_str(r#"{"x":[{"numeric":[">",1]}]}"#).unwrap();
        assert!(!matches(&range, &json!({"x":9007199254740993_u64})));
        let scientific = from_str(r#"{"x":[{"numeric":["=",1.00e300]}]}"#).unwrap();
        validate(&scientific).unwrap();
        assert!(matches(&scientific, &from_str(r#"{"x":1e300}"#).unwrap()));
        let rounded = from_str(r#"{"x":[{"numeric":["=",9007199254740993.0]}]}"#).unwrap();
        assert!(validate(&rounded).is_err());
        let negated = from_str(r#"{"x":[{"anything-but":[9007199254740993,7]}]}"#).unwrap();
        assert!(validate(&negated).is_err());
        let literal = from_str(r#"{"x":[9007199254740993]}"#).unwrap();
        validate(&literal).unwrap();
        assert!(matches(&literal, &json!({"x":9007199254740993_u64})));
    }

    #[test]
    fn numeric_exclusions_match_equivalent_spellings_only_in_current_commands() {
        for raw_pattern in [
            r#"{"x":[{"anything-but":300}]}"#,
            r#"{"x":[{"anything-but":[300,7]}]}"#,
        ] {
            let pattern = from_str(raw_pattern).unwrap();
            validate(&pattern).unwrap();
            for spelling in ["300.0", "3e2"] {
                let event = from_str(&format!(r#"{{"x":{spelling}}}"#)).unwrap();
                assert!(!matches(&pattern, &event));
                assert!(matches_prepared(&pattern, &event, MatchMode::Aws));
                assert!(matches_prepared(&pattern, &event, MatchMode::Legacy));
            }
            for raw_event in [
                r#"{"x":"300"}"#,
                r#"{"x":301}"#,
                r#"{"x":9007199254740993}"#,
            ] {
                assert!(matches(&pattern, &from_str(raw_event).unwrap()));
            }
        }
    }

    #[test]
    fn stored_patterns_with_unrepresentable_operands_keep_working() {
        let numeric = from_str(r#"{"x":[{"numeric":[">",1.23456789012345678]}]}"#).unwrap();
        assert!(validate(&numeric).is_err());
        assert!(matches(&numeric, &json!({"x":2})));
        assert!(!matches(&numeric, &json!({"x":6_000_000_000u64})));
        for raw_pattern in [
            r#"{"x":[{"anything-but":9007199254740993}]}"#,
            r#"{"x":[{"anything-but":[9007199254740993]}]}"#,
        ] {
            let pattern = from_str(raw_pattern).unwrap();
            assert!(validate(&pattern).is_err());
            assert!(!matches(&pattern, &json!({"x":9007199254740993u64})));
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
