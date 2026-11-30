use anyhow::{Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::{Url, header::HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub account_id: String,
    pub region: String,
    pub principals: BTreeMap<String, Principal>,
    #[serde(default)]
    pub queues: BTreeMap<String, Queue>,
    #[serde(default)]
    pub https_targets: BTreeMap<String, Https>,
    #[serde(default)]
    pub process_targets: BTreeMap<String, ProcessTarget>,
    pub outbound_ca_file: Option<std::path::PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    pub secret_key: String,
    #[serde(default)]
    pub targets: BTreeSet<String>,
    // Setting this field makes the credential publish-only. Omission preserves admin access.
    pub publish_buses: Option<BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    pub url: Url,
    pub credentials: QueueCredentials,
    #[serde(default)]
    pub content_based_deduplication: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessTarget {
    pub worker_url: Url,
    pub job: String,
    pub token: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Https {
    pub url: Url,
    pub bearer_token: Option<String>,
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            account_valid(&self.account_id),
            "account_id must contain 12 digits"
        );
        ensure!(
            !self.region.is_empty()
                && self
                    .region
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid region"
        );
        ensure!(
            !self.principals.is_empty(),
            "configure at least one principal"
        );
        for (key, principal) in &self.principals {
            ensure!(
                credential_valid(key, &principal.secret_key),
                "invalid principal credential"
            );
            ensure!(
                principal
                    .targets
                    .iter()
                    .all(|arn| self.queues.contains_key(arn)
                        || self.https_targets.contains_key(arn)
                        || self.process_targets.contains_key(arn)
                        || self.target_bus(arn).is_some()),
                "principal grants must name a configured destination"
            );
            if let Some(buses) = &principal.publish_buses {
                ensure!(
                    !buses.is_empty()
                        && buses.iter().all(|name| name_valid(name, 256))
                        && principal.targets.is_empty(),
                    "publish-only credentials require local bus names and cannot grant targets"
                );
            }
        }
        for (arn, queue) in &self.queues {
            let (region, account, name) = queue_arn(arn)?;
            ensure!(
                region == self.region,
                "queue bindings must be in the configured region"
            );
            ensure!(
                valid_url(&queue.url)
                    && queue.url.query().is_none()
                    && queue.url.path() == format!("/{account}/{name}"),
                "SQS binding URL must end in the exact /account/queue-name path"
            );
            ensure!(
                credential_valid(&queue.credentials.access_key, &queue.credentials.secret_key)
                    && queue
                        .credentials
                        .session_token
                        .as_ref()
                        .is_none_or(|v| !v.is_empty() && HeaderValue::from_str(v).is_ok()),
                "invalid outbound SQS credential"
            );
            ensure!(
                !queue.content_based_deduplication || name.ends_with(".fifo"),
                "content-based deduplication applies only to FIFO queues"
            );
        }
        let prefix = format!(
            "arn:weeny:events:{}:{}:https/",
            self.region, self.account_id
        );
        for (arn, target) in &self.https_targets {
            ensure!(
                arn.strip_prefix(&prefix)
                    .is_some_and(|name| name_valid(name, 64)),
                "invalid local HTTPS target ARN"
            );
            ensure!(
                target.url.scheme() == "https" && valid_url(&target.url),
                "webhook must be an HTTPS URL"
            );
            ensure!(
                target
                    .bearer_token
                    .as_ref()
                    .is_none_or(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_graphic())),
                "invalid webhook bearer token"
            );
        }
        let prefix = format!(
            "arn:weeny:events:{}:{}:process/",
            self.region, self.account_id
        );
        for (arn, target) in &self.process_targets {
            let url = &target.worker_url;
            ensure!(
                arn.strip_prefix(&prefix)
                    .is_some_and(|name| name_valid(name, 64)),
                "invalid process target ARN"
            );
            let loopback = match url.host() {
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                _ => false,
            };
            ensure!(
                valid_url(url)
                    && (url.scheme() == "https" || (url.scheme() == "http" && loopback))
                    && url.path() == "/"
                    && url.query().is_none(),
                "worker URL must be an HTTPS or loopback HTTP origin"
            );
            ensure!(name_valid(&target.job, 64), "invalid worker job name");
            ensure!(
                target.token.len() >= 32 && target.token.bytes().all(|b| b.is_ascii_graphic()),
                "worker token must contain at least 32 printable non-space bytes"
            );
        }
        Ok(())
    }

    pub fn bus_arn(&self, name: &str) -> String {
        format!(
            "arn:aws:events:{}:{}:event-bus/{name}",
            self.region, self.account_id
        )
    }

    pub fn local_bus(&self, value: &str) -> Option<String> {
        let prefix = self.bus_arn("");
        let name = value.strip_prefix(&prefix).unwrap_or(value);
        name_valid(name, 256).then(|| name.to_owned())
    }

    pub fn target_bus(&self, arn: &str) -> Option<String> {
        let name = arn.strip_prefix(&self.bus_arn(""))?;
        name_valid(name, 256).then(|| name.to_owned())
    }

    pub fn rule_arn(&self, bus: &str, name: &str) -> String {
        let rule = if bus == "default" {
            name.to_owned()
        } else {
            format!("{bus}/{name}")
        };
        format!(
            "arn:aws:events:{}:{}:rule/{rule}",
            self.region, self.account_id
        )
    }
}

fn account_valid(value: &str) -> bool {
    value.len() == 12 && value.bytes().all(|b| b.is_ascii_digit())
}

fn credential_valid(key: &str, secret: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        && secret.len() >= 16
        && secret.bytes().all(|b| b.is_ascii_graphic())
}

fn valid_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
}

pub fn name_valid(name: &str, max: usize) -> bool {
    !name.is_empty()
        && name.len() <= max
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

pub fn queue_arn(arn: &str) -> Result<(&str, &str, &str)> {
    let fields = arn.split(':').collect::<Vec<_>>();
    let ["arn", "aws", "sqs", region, account, name] = fields.as_slice() else {
        anyhow::bail!("expected an AWS SQS ARN");
    };
    let base = name.strip_suffix(".fifo").unwrap_or(name);
    ensure!(
        !region.is_empty()
            && account_valid(account)
            && !base.is_empty()
            && name.len() <= 80
            && base
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "invalid SQS ARN"
    );
    Ok((region, account, name))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Tag {
    pub key: String,
    pub value: String,
}

pub fn tags_valid(tags: &[Tag]) -> bool {
    let mut seen = BTreeSet::new();
    tags.len() <= 50
        && tags.iter().all(|tag| {
            tag_key_valid(&tag.key) && tag.value.chars().count() <= 256 && seen.insert(&tag.key)
        })
}

pub fn tag_key_valid(key: &str) -> bool {
    !key.is_empty() && key.chars().count() <= 128 && !key.to_ascii_lowercase().starts_with("aws:")
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Target {
    pub id: String,
    pub arn: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_transformer: Option<crate::transform::InputTransformer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqs_parameters: Option<SqsParameters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_config: Option<DeadLetterConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SqsParameters {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_group_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct DeadLetterConfig {
    pub arn: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct RetryPolicy {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maximum_event_age_in_seconds: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maximum_retry_attempts: Option<u32>,
}

impl Target {
    pub fn validate(&self, config: &Config, principal: &Principal, source_bus: &str) -> Result<()> {
        ensure!(name_valid(&self.id, 64), "invalid target ID");
        ensure!(
            principal.targets.contains(&self.arn),
            "target ARN is unsupported or not granted"
        );
        if let Some(destination_bus) = config.target_bus(&self.arn) {
            ensure!(
                destination_bus != source_bus,
                "cannot forward to the source bus"
            );
            ensure!(
                self.sqs_parameters.is_none()
                    && self.input.is_none()
                    && self.input_path.is_none()
                    && self.input_transformer.is_none(),
                "bus targets forward the original event without input overrides"
            );
        } else if let Some(queue) = config.queues.get(&self.arn) {
            let group = self
                .sqs_parameters
                .as_ref()
                .and_then(|p| p.message_group_id.as_deref());
            if self.arn.ends_with(".fifo") {
                ensure!(
                    queue.content_based_deduplication && group.is_some(),
                    "FIFO target requires content-based deduplication and MessageGroupId"
                );
            }
            if let Some(group) = group {
                ensure!(
                    group.len() <= 100
                        && if group.starts_with("$.") {
                            path_parts(group).is_some_and(|parts| {
                                !parts.iter().any(|p| matches!(p, PathPart::Wildcard))
                            })
                        } else {
                            group_valid(group)
                        },
                    "invalid static or dynamic SQS MessageGroupId"
                );
            }
        } else {
            ensure!(
                config.https_targets.contains_key(&self.arn)
                    || config.process_targets.contains_key(&self.arn),
                "unsupported target ARN"
            );
            ensure!(
                self.sqs_parameters.is_none(),
                "SqsParameters require an SQS target"
            );
        }
        ensure!(
            [
                self.input.is_some(),
                self.input_path.is_some(),
                self.input_transformer.is_some()
            ]
            .into_iter()
            .filter(|set| *set)
            .count()
                <= 1,
            "Input, InputPath and InputTransformer are mutually exclusive"
        );
        if let Some(input) = &self.input {
            ensure!(
                input.len() <= 8192 && serde_json::from_str::<Value>(input).is_ok(),
                "Input must be valid JSON of at most 8192 bytes"
            );
        }
        if let Some(transformer) = &self.input_transformer {
            transformer.validate()?;
        }
        if let Some(path) = &self.input_path {
            ensure!(
                path.len() <= 256 && path_valid(path),
                "InputPath supports $, dot-separated keys, numeric array indices and wildcards"
            );
        }
        if let Some(dlq) = &self.dead_letter_config {
            ensure!(
                config.queues.contains_key(&dlq.arn)
                    && !dlq.arn.ends_with(".fifo")
                    && principal.targets.contains(&dlq.arn),
                "DLQ must be a granted SQS Standard queue"
            );
        }
        if let Some(retry) = self.retry_policy {
            ensure!(
                retry
                    .maximum_event_age_in_seconds
                    .is_none_or(|n| (60..=86_400).contains(&n))
                    && retry.maximum_retry_attempts.is_none_or(|n| n <= 185),
                "invalid RetryPolicy"
            );
        }
        Ok(())
    }

    pub fn render(&self, event: &Value, rule: &str, accepted: i64) -> Option<String> {
        if let Some(input) = &self.input {
            return Some(input.clone());
        }
        if let Some(transformer) = &self.input_transformer {
            return transformer.render(event, rule, accepted);
        }
        match &self.input_path {
            Some(path) => project(event, path).map(|value| value.to_string()),
            None => Some(event.to_string()),
        }
    }

    pub fn message_group<'a>(&'a self, event: &'a Value) -> Result<Option<&'a str>, &'static str> {
        let Some(group) = self
            .sqs_parameters
            .as_ref()
            .and_then(|p| p.message_group_id.as_deref())
        else {
            return Ok(None);
        };
        if group.starts_with("$.") {
            return select(event, group)
                .and_then(Value::as_str)
                .filter(|v| group_valid(v))
                .map(Some)
                .ok_or("Dynamic SQS MessageGroupId did not resolve to a valid group");
        }
        Ok(Some(group))
    }
}

fn group_valid(group: &str) -> bool {
    !group.is_empty() && group.len() <= 100 && group.bytes().all(|b| b.is_ascii_graphic())
}

enum PathPart<'a> {
    Key(&'a str),
    Index(usize),
    Wildcard,
}

fn path_parts(path: &str) -> Option<Vec<PathPart<'_>>> {
    let mut rest = path.strip_prefix('$')?;
    let mut parts = Vec::new();
    while !rest.is_empty() {
        if let Some(field) = rest.strip_prefix('.') {
            if let Some(tail) = field.strip_prefix('*') {
                parts.push(PathPart::Wildcard);
                rest = tail;
                continue;
            }
            let len = field
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'/'))
                .count();
            if len == 0 {
                return None;
            }
            parts.push(PathPart::Key(&field[..len]));
            rest = &field[len..];
        } else {
            let (index, tail) = rest.strip_prefix('[')?.split_once(']')?;
            if index == "*" {
                parts.push(PathPart::Wildcard);
                rest = tail;
                continue;
            }
            if index.is_empty() || !index.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            parts.push(PathPart::Index(index.parse().ok()?));
            rest = tail;
        }
    }
    Some(parts)
}

pub fn path_valid(path: &str) -> bool {
    path_parts(path).is_some()
}

fn select<'a>(event: &'a Value, path: &str) -> Option<&'a Value> {
    path_parts(path)?
        .into_iter()
        .try_fold(event, |value, part| match part {
            PathPart::Key(key) => value.as_object()?.get(key),
            PathPart::Index(index) => value.as_array()?.get(index),
            PathPart::Wildcard => None,
        })
}

pub fn project(event: &Value, path: &str) -> Option<Value> {
    fn walk(value: &Value, parts: &[PathPart<'_>]) -> Option<Value> {
        match parts.split_first() {
            None => Some(value.clone()),
            Some((PathPart::Key(key), tail)) => walk(value.get(*key)?, tail),
            Some((PathPart::Index(index), tail)) => walk(value.as_array()?.get(*index)?, tail),
            Some((PathPart::Wildcard, tail)) => {
                let values: Box<dyn Iterator<Item = &Value>> = match value {
                    Value::Array(items) => Box::new(items.iter()),
                    Value::Object(items) => Box::new(items.values()),
                    _ => return None,
                };
                Some(Value::Array(
                    values.filter_map(|item| walk(item, tail)).collect(),
                ))
            }
        }
    }
    walk(event, &path_parts(path)?)
}

pub fn now() -> i64 {
    Utc::now().timestamp_millis()
}

pub fn event_time(millis: i64) -> Option<String> {
    let time = DateTime::from_timestamp_millis(millis)?;
    let precision = if millis.rem_euclid(1000) == 0 {
        SecondsFormat::Secs
    } else {
        SecondsFormat::Millis
    };
    Some(time.to_rfc3339_opts(precision, true))
}

#[cfg(test)]
mod path_tests {
    use super::*;
    #[test]
    fn indexes_select_array_elements_without_turning_object_keys_into_indexes() {
        let event = serde_json::json!({"detail":{"matrix":[[{"0":"value"}]]}});
        assert_eq!(
            select(&event, "$.detail.matrix[0][0].0"),
            Some(&Value::from("value"))
        );
        assert!(select(&event, "$.detail.matrix[2]").is_none());
        for invalid in ["$.a[]", "$.a[-1]", "$.a[0]b", "$..name"] {
            assert!(!path_valid(invalid));
        }
    }
}
