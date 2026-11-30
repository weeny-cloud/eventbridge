use crate::model::{event_time, path_valid, project};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const BUILTINS: &[&str] = &[
    "aws.events.rule-arn",
    "aws.events.rule-name",
    "aws.events.event.ingestion-time",
    "aws.events.event",
    "aws.events.event.json",
];
const MAX_OUTPUT: usize = 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct InputTransformer {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    input_paths_map: BTreeMap<String, String>,
    input_template: String,
}

impl InputTransformer {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.input_paths_map.len() <= 100
                && self.input_paths_map.iter().all(|(name, path)| {
                    (1..=256).contains(&name.len())
                        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                        && !name.starts_with("AWS")
                        && path.len() <= 256
                        && path_valid(path)
                }),
            "invalid InputPathsMap"
        );
        ensure!(
            (1..=8192).contains(&self.input_template.len()),
            "invalid InputTemplate length"
        );
        let sample = self.expand(|name| {
            (self.input_paths_map.contains_key(name) || BUILTINS.contains(&name))
                .then_some(Value::String("value".into()))
        });
        ensure!(
            sample.is_some(),
            "InputTemplate must produce JSON and reference defined variables"
        );
        Ok(())
    }

    pub fn render(&self, event: &Value, rule: &str, accepted: i64) -> Option<String> {
        self.expand(|name| {
            Some(match name {
                "aws.events.rule-arn" => rule.into(),
                "aws.events.rule-name" => rule.rsplit('/').next()?.into(),
                "aws.events.event.ingestion-time" => event_time(accepted)?.into(),
                "aws.events.event.json" => event.clone(),
                "aws.events.event" => {
                    let mut metadata = event.as_object()?.clone();
                    metadata.remove("detail");
                    Value::Object(metadata)
                }
                name => project(event, self.input_paths_map.get(name)?)
                    .unwrap_or_else(|| Value::String(String::new())),
            })
        })
    }

    fn expand(&self, mut resolve: impl FnMut(&str) -> Option<Value>) -> Option<String> {
        let mut rest = self.input_template.as_str();
        let mut out = String::new();
        let mut quoted = false;
        let mut escaped = false;
        while let Some(c) = rest.chars().next() {
            rest = &rest[c.len_utf8()..];
            if !escaped
                && c == '<'
                && let Some((name, tail)) = rest.split_once('>')
                && !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
            {
                if !quoted && tail.trim_start().starts_with(':') {
                    return None;
                }
                let value = resolve(name)?;
                let encoded = if quoted {
                    let mut text = String::new();
                    append_template_text(&mut text, &value);
                    let quoted = serde_json::to_string(&text).ok()?;
                    quoted[1..quoted.len() - 1].to_owned()
                } else {
                    value.to_string()
                };
                if out.len() + encoded.len() > MAX_OUTPUT {
                    return None;
                }
                out.push_str(&encoded);
                rest = tail;
                continue;
            }
            out.push(c);
            if !escaped && c == '"' {
                quoted = !quoted;
            }
            escaped = quoted && !escaped && c == '\\';
        }
        if out.len() > MAX_OUTPUT {
            return None;
        }
        // Embedded values were individually encoded. Deserializing the outer
        // value also catches missing separators or placeholders outside values.
        serde_json::from_str::<&serde_json::value::RawValue>(&out).ok()?;
        Some(out)
    }
}

fn append_template_text(out: &mut String, value: &Value) {
    match value {
        Value::String(text) => out.push_str(text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                append_template_text(out, item);
            }
            out.push(']');
        }
        Value::Object(fields) => {
            out.push('{');
            for (index, (key, value)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(key);
                out.push(':');
                append_template_text(out, value);
            }
            out.push('}');
        }
        literal => out.push_str(&literal.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn templates_escape_strings_and_preserve_json_types() {
        let transformer: InputTransformer = serde_json::from_value(json!({
            "InputPathsMap":{"ids":"$.detail.items[*].id","subject":"$.detail.subject"},
            "InputTemplate":r#"{"ids":<ids>,"message":"Note: <subject>","rule":<aws.events.rule-name>}"#
        })).unwrap();
        transformer.validate().unwrap();
        let event = json!({"detail":{"subject":"text \"quoted\"","items":[{"id":1},{"id":2}]}});
        let rendered = transformer.render(&event, "example/rule", 0).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&rendered).unwrap(),
            json!({"ids":[1,2],"message":"Note: text \"quoted\"","rule":"rule"})
        );
    }
    #[test]
    fn templates_follow_recorded_missing_null_and_array_rendering() {
        let transformer: InputTransformer = serde_json::from_value(json!({
            "InputPathsMap":{
                "missing":"$.items[9]","null":"$.empty","items":"$.items"
            },
            "InputTemplate":r#"{"missing":<missing>,"value":<null>,"nullText":"<null>","arrayText":"<items>"}"#
        })).unwrap();
        transformer.validate().unwrap();
        let event = json!({"empty":null,"items":["hi",{"key":"value"}]});
        let rendered = transformer.render(&event, "example/rule", 0).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&rendered).unwrap(),
            json!({"missing":"","value":null,"nullText":"null","arrayText":"[hi,{key:value}]"})
        );
    }

    #[test]
    fn quoted_container_references_escape_the_original_text_once() {
        let transformer: InputTransformer = serde_json::from_value(json!({
            "InputPathsMap":{"items":"$.items"},
            "InputTemplate":r#"{"text":"<items>"}"#
        }))
        .unwrap();
        let event = json!({"items":[{"k\t": "a\\b\"c"}]});
        let rendered = transformer.render(&event, "example/rule", 0).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&rendered).unwrap(),
            json!({"text":"[{k\t:a\\b\"c}]"})
        );
    }

    #[test]
    fn output_limit_includes_the_template_suffix() {
        let transformer: InputTransformer = serde_json::from_value(json!({
            "InputPathsMap":{"text":"$.text"},
            "InputTemplate":"<text>  "
        }))
        .unwrap();
        // The string plus its JSON quotes fills the limit before adding the suffix.
        let event = json!({"text":"x".repeat(MAX_OUTPUT - 2)});
        assert!(transformer.render(&event, "rule/example", 0).is_none());
    }
}
