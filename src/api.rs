use crate::{
    auth,
    catalog::{self, Mutation, Page, Read, TargetEntry},
    cluster::Engine,
    model::{self, Config, Principal, Tag, Target, name_valid, now},
    pattern,
    store::{self, Answer, Command, EntryError, PublishEvent},
};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, OriginalUri, Path, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
struct App {
    engine: Engine,
    config: Arc<Config>,
}

type Parsed<T> = Result<T, Answer>;

pub fn router(engine: Engine, config: Arc<Config>) -> Router {
    Router::new()
        .route("/", post(rpc))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .route("/deliveries", get(deliveries))
        .route("/events/{id}", get(event))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(App { engine, config })
}

async fn ready(State(app): State<App>) -> StatusCode {
    if app.engine.ready().await {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(app): State<App>) -> Response {
    match store::metrics(&app.engine.db).await {
        Ok(stats) => (
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
            format!(
                "weeny_eventbridge_leader {}\n{stats}",
                u8::from(app.engine.may_dispatch())
            ),
        )
            .into_response(),
        Err(error) => db_error(error).into_response(),
    }
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        let mut response = (
            StatusCode::from_u16(self.status).expect("internal status code"),
            [(header::CONTENT_TYPE, "application/x-amz-json-1.1")],
            if self.body.is_null() {
                String::new()
            } else {
                self.body.to_string()
            },
        )
            .into_response();
        let headers = response.headers_mut();
        headers.insert(
            "x-amzn-requestid",
            HeaderValue::from_str(&Uuid::new_v4().to_string()).unwrap(),
        );
        if let Some(code) = self.body["__type"].as_str()
            && let Ok(value) = HeaderValue::from_str(code)
        {
            headers.insert("x-amzn-errortype", value);
        }
        response
    }
}

fn db_error(error: anyhow::Error) -> Answer {
    eprintln!("EventBridge state query failed: {error:#}");
    Answer::error(500, "InternalException", "Could not read EventBridge state")
}

fn authenticate<'a>(
    app: &'a App,
    method: Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Parsed<&'a Principal> {
    let access = auth::verify(&method, uri, headers, body, &app.config.region, |key| {
        app.config
            .principals
            .get(key)
            .map(|p| p.secret_key.as_str())
    })
    .ok_or_else(|| Answer::error(403, "InvalidSignatureException", "Invalid SigV4 request"))?;
    Ok(&app.config.principals[&access])
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Parsed<T> {
    serde_json::from_slice(body).map_err(|error| Answer::invalid(error.to_string()))
}

enum Operation {
    Write(Command),
    Read(Read),
    ArchiveRead(crate::archive::Read),
    TestPattern(bool),
}

impl From<Mutation> for Operation {
    fn from(mutation: Mutation) -> Self {
        Self::Write(Command::Catalog(mutation))
    }
}

impl From<Read> for Operation {
    fn from(read: Read) -> Self {
        Self::Read(read)
    }
}

fn denied() -> Answer {
    Answer::error(
        403,
        "AccessDeniedException",
        "Credential grants publishing only",
    )
}

async fn rpc(
    State(app): State<App>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Answer {
    let Ok(body) = body else {
        return Answer::invalid("Could not read request body within the HTTP size limit");
    };
    let principal = match authenticate(&app, Method::POST, &uri, &headers, &body) {
        Ok(p) => p,
        Err(answer) => return answer,
    };
    let action = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("AWSEvents."))
        .unwrap_or_default();
    if principal.publish_buses.is_some() && action != "PutEvents" {
        return denied();
    }
    let request = match parse_operation(&app.config, principal, action, &body) {
        Ok(request) => request,
        Err(answer) => return answer,
    };
    match request {
        Operation::Write(command) => app.engine.write(command).await,
        Operation::Read(read) => {
            if !app.engine.ready().await {
                return Answer::unavailable();
            }
            app.engine
                .db
                .run(move |db| catalog::read(db, read))
                .await
                .unwrap_or_else(db_error)
        }
        Operation::ArchiveRead(read) => {
            if !app.engine.ready().await {
                return Answer::unavailable();
            }
            app.engine
                .db
                .run(move |db| crate::archive::read(db, read))
                .await
                .unwrap_or_else(db_error)
        }
        Operation::TestPattern(matches) => Answer::ok(json!({"Result":matches})),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct CreateBus {
    name: String,
    description: Option<String>,
    #[serde(default)]
    tags: Vec<Tag>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct UpdateBus {
    #[serde(default = "default_bus")]
    name: String,
    description: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct DescribeBus {
    #[serde(default = "default_bus")]
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct DeleteBus {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct ListBuses {
    name_prefix: Option<String>,
    next_token: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct PutRule {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    name: String,
    event_pattern: String,
    state: Option<RuleState>,
    description: Option<String>,
    #[serde(default)]
    tags: Vec<Tag>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RuleState {
    Enabled,
    Disabled,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct RuleKey {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct DeleteRule {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    name: String,
    #[serde(rename = "Force")]
    _force: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct ListRules {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    name_prefix: Option<String>,
    next_token: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct ListRuleNamesByTarget {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    target_arn: String,
    next_token: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct PutTargets {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    rule: String,
    targets: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct RemoveTargets {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    rule: String,
    ids: Vec<String>,
    #[serde(rename = "Force")]
    _force: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct ListTargets {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    rule: String,
    next_token: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceArn {
    #[serde(rename = "ResourceARN")]
    arn: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct TagResource {
    #[serde(rename = "ResourceARN")]
    arn: String,
    tags: Vec<Tag>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct UntagResource {
    #[serde(rename = "ResourceARN")]
    arn: String,
    tag_keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct TestPattern {
    event_pattern: String,
    event: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct PutEvents {
    entries: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct EventEntry {
    #[serde(default = "default_bus")]
    event_bus_name: String,
    source: String,
    detail_type: String,
    detail: String,
    #[serde(default)]
    resources: Vec<String>,
    time: Option<f64>,
}

fn default_bus() -> String {
    "default".into()
}

fn bus(config: &Config, name: &str) -> Parsed<String> {
    config
        .local_bus(name)
        .ok_or_else(|| Answer::invalid("Expected a local event bus name or ARN"))
}

fn valid(condition: bool, message: &str) -> Parsed<()> {
    if condition {
        Ok(())
    } else {
        Err(Answer::invalid(message))
    }
}

fn rule(name: &str) -> Parsed<()> {
    valid(name_valid(name, 64), "Invalid rule name")
}

fn description(value: Option<&str>) -> Parsed<()> {
    valid(
        value.is_none_or(|s| s.chars().count() <= 512),
        "Description exceeds 512 characters",
    )
}

fn tags(values: &[Tag]) -> Parsed<()> {
    valid(
        model::tags_valid(values),
        "Expected at most 50 unique valid tags",
    )
}

fn prefix(value: Option<String>, max: usize) -> Parsed<String> {
    valid(
        value.as_ref().is_none_or(|p| name_valid(p, max)),
        "Invalid NamePrefix",
    )?;
    Ok(value.unwrap_or_default())
}

fn resource_arn(arn: &str) -> Parsed<()> {
    valid(!arn.is_empty() && arn.len() <= 1600, "Invalid resource ARN")
}

fn page(scope: &[&str], limit: Option<usize>, token: Option<String>) -> Parsed<Page> {
    let limit = limit.unwrap_or(100);
    valid((1..=100).contains(&limit), "Limit must be 1 to 100")?;
    let scope = auth::digest(&serde_json::to_vec(scope).expect("page key serializes"));
    let after = match token {
        Some(token) => {
            let (bound, after) = token
                .split_once('.')
                .ok_or_else(|| Answer::invalid("Invalid NextToken"))?;
            valid(
                bound == scope && name_valid(after, 256),
                "Invalid NextToken",
            )?;
            after.into()
        }
        None => String::new(),
    };
    Ok(Page {
        limit,
        after,
        scope,
    })
}

fn parse_pattern(raw: &str) -> Parsed<Value> {
    let invalid = |message: &str| Answer::error(400, "InvalidEventPatternException", message);
    if raw.len() > 4096 {
        return Err(invalid("EventPattern exceeds 4096 bytes"));
    }
    let pattern =
        serde_json::from_str(raw).map_err(|_| invalid("EventPattern must be valid JSON"))?;
    pattern::validate(&pattern).map_err(|message| invalid(&message))?;
    Ok(pattern)
}

fn parse_operation(
    config: &Config,
    principal: &Principal,
    action: &str,
    body: &[u8],
) -> Parsed<Operation> {
    match action {
        "PutEvents" => {
            let input: PutEvents = parse(body)?;
            valid(
                (1..=10).contains(&input.entries.len()),
                "Entries must contain 1 to 10 events",
            )?;
            valid(
                input.entries.iter().any(|entry| {
                    ["Source", "DetailType", "Detail"]
                        .iter()
                        .all(|key| entry.get(*key).is_some_and(Value::is_string))
                }),
                "At least one entry must include Source, DetailType and Detail",
            )?;
            let time = now();
            let entries = input
                .entries
                .into_iter()
                .map(|value| publish_entry(config, principal, value, time))
                .collect::<Vec<_>>();
            let total: usize = entries
                .iter()
                .filter_map(|r| r.as_ref().ok())
                .map(|(_, size)| size)
                .sum();
            valid(
                total < 1024 * 1024,
                "PutEvents entry total must be below 1 MiB",
            )?;
            let entries = entries
                .into_iter()
                .map(|entry| entry.map(|(event, _)| event))
                .collect();
            Ok(Operation::Write(Command::PublishAws(store::PublishBatch {
                time,
                entries,
            })))
        }
        "CreateEventBus" => {
            let input: CreateBus = parse(body)?;
            valid(
                name_valid(&input.name, 256) && input.name != "default",
                "Invalid custom event bus name",
            )?;
            description(input.description.as_deref())?;
            tags(&input.tags)?;
            Ok(Mutation::CreateBus {
                arn: config.bus_arn(&input.name),
                name: input.name,
                description: input.description,
                time: now(),
                tags: input.tags,
            }
            .into())
        }
        "UpdateEventBus" => {
            let input: UpdateBus = parse(body)?;
            valid(name_valid(&input.name, 256), "Invalid event bus name")?;
            description(input.description.as_deref())?;
            Ok(Mutation::UpdateBus {
                name: input.name,
                description: input.description,
                time: now(),
            }
            .into())
        }
        "DeleteEventBus" => {
            let input: DeleteBus = parse(body)?;
            valid(
                name_valid(&input.name, 256) && input.name != "default",
                "Invalid custom event bus name",
            )?;
            Ok(Mutation::DeleteBus { name: input.name }.into())
        }
        "DescribeEventBus" => {
            let input: DescribeBus = parse(body)?;
            Ok(Read::DescribeBus {
                name: bus(config, &input.name)?,
            }
            .into())
        }
        "ListEventBuses" => {
            let input: ListBuses = parse(body)?;
            let prefix = prefix(input.name_prefix, 256)?;
            let page = page(&[action, &prefix], input.limit, input.next_token)?;
            Ok(Read::ListBuses { prefix, page }.into())
        }
        "PutRule" => {
            let input: PutRule = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.name)?;
            parse_pattern(&input.event_pattern)?;
            description(input.description.as_deref())?;
            tags(&input.tags)?;
            Ok(Mutation::PutRule {
                arn: config.rule_arn(&bus, &input.name),
                bus,
                name: input.name,
                account: config.account_id.clone(),
                pattern: input.event_pattern,
                description: input.description,
                enabled: input.state != Some(RuleState::Disabled),
                tags: input.tags,
            }
            .into())
        }
        "DeleteRule" => {
            let input: DeleteRule = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.name)?;
            Ok(Mutation::DeleteRule {
                bus,
                name: input.name,
            }
            .into())
        }
        "DescribeRule" | "EnableRule" | "DisableRule" => {
            let input: RuleKey = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.name)?;
            if action == "DescribeRule" {
                Ok(Read::DescribeRule {
                    bus,
                    name: input.name,
                }
                .into())
            } else {
                Ok(Mutation::RuleState {
                    bus,
                    name: input.name,
                    enabled: action == "EnableRule",
                }
                .into())
            }
        }
        "ListRules" => {
            let input: ListRules = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            let prefix = prefix(input.name_prefix, 64)?;
            let page = page(&[action, &bus, &prefix], input.limit, input.next_token)?;
            Ok(Read::ListRules { bus, prefix, page }.into())
        }
        "ListRuleNamesByTarget" => {
            let input: ListRuleNamesByTarget = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            resource_arn(&input.target_arn)?;
            let page = page(
                &[action, &bus, &input.target_arn],
                input.limit,
                input.next_token,
            )?;
            Ok(Read::ListRuleNamesByTarget {
                bus,
                arn: input.target_arn,
                page,
            }
            .into())
        }
        "PutTargets" => {
            let input: PutTargets = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.rule)?;
            valid(
                (1..=100).contains(&input.targets.len()),
                "Targets must contain 1 to 100 entries",
            )?;
            let mut seen = BTreeSet::new();
            let mut entries = Vec::new();
            for value in input.targets {
                let id = value["Id"].as_str().unwrap_or_default().to_owned();
                valid(
                    name_valid(&id, 64) && seen.insert(id.clone()),
                    "Expected unique valid target IDs",
                )?;
                let target = serde_json::from_value::<Target>(value)
                    .map_err(|error| EntryError::new("ValidationException", error.to_string()))
                    .and_then(|target| {
                        target.validate(config, principal, &bus).map_err(|error| {
                            EntryError::new("ValidationException", error.to_string())
                        })?;
                        Ok(target)
                    });
                entries.push(TargetEntry { id, target });
            }
            Ok(Mutation::PutTargets {
                bus,
                rule: input.rule,
                entries,
            }
            .into())
        }
        "RemoveTargets" => {
            let input: RemoveTargets = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.rule)?;
            valid(
                (1..=100).contains(&input.ids.len())
                    && input.ids.iter().all(|id| name_valid(id, 64)),
                "Expected 1 to 100 valid target IDs",
            )?;
            Ok(Mutation::RemoveTargets {
                bus,
                rule: input.rule,
                ids: input.ids,
            }
            .into())
        }
        "ListTargetsByRule" => {
            let input: ListTargets = parse(body)?;
            let bus = bus(config, &input.event_bus_name)?;
            rule(&input.rule)?;
            let page = page(&[action, &bus, &input.rule], input.limit, input.next_token)?;
            Ok(Read::ListTargets {
                bus,
                rule: input.rule,
                page,
            }
            .into())
        }
        "TagResource" => {
            let input: TagResource = parse(body)?;
            resource_arn(&input.arn)?;
            tags(&input.tags)?;
            Ok(Mutation::Tags {
                arn: input.arn,
                put: input.tags,
                remove: vec![],
            }
            .into())
        }
        "UntagResource" => {
            let input: UntagResource = parse(body)?;
            resource_arn(&input.arn)?;
            valid(
                input.tag_keys.len() <= 50
                    && input.tag_keys.iter().all(|key| model::tag_key_valid(key)),
                "Expected at most 50 valid tag keys",
            )?;
            Ok(Mutation::Tags {
                arn: input.arn,
                put: vec![],
                remove: input.tag_keys,
            }
            .into())
        }
        "ListTagsForResource" => {
            let input: ResourceArn = parse(body)?;
            resource_arn(&input.arn)?;
            Ok(Read::ListTags { arn: input.arn }.into())
        }
        "CreateArchive" | "UpdateArchive" => {
            let input: crate::archive::ArchiveInput = parse(body)?;
            valid(name_valid(&input.archive_name, 48), "Invalid archive name")?;
            description(input.description.as_deref())?;
            if let Some(pattern) = &input.event_pattern {
                parse_pattern(pattern)?;
            }
            let time = now();
            let mutation = if action == "CreateArchive" {
                crate::archive::create(config, input, time)?
            } else {
                valid(
                    input.event_source_arn.is_none(),
                    "Cannot change the source bus of an archive",
                )?;
                crate::archive::Mutation::Update {
                    name: input.archive_name,
                    description: input.description,
                    pattern: input.event_pattern,
                    days: input.retention_days,
                    time,
                }
            };
            Ok(Operation::Write(Command::ArchiveAws(mutation)))
        }
        "DescribeArchive" | "DeleteArchive" => {
            let input: crate::archive::ArchiveKey = parse(body)?;
            valid(name_valid(&input.archive_name, 48), "Invalid archive name")?;
            if action == "DescribeArchive" {
                Ok(Operation::ArchiveRead(crate::archive::Read::Archive(
                    input.archive_name,
                )))
            } else {
                Ok(Operation::Write(Command::ArchiveAws(
                    crate::archive::Mutation::Delete(input.archive_name),
                )))
            }
        }
        "StartReplay" => {
            let input: crate::archive::ReplayInput = parse(body)?;
            valid(name_valid(&input.replay_name, 64), "Invalid replay name")?;
            description(input.description.as_deref())?;
            Ok(Operation::Write(Command::ArchiveAws(
                crate::archive::start(config, input, now())?,
            )))
        }
        "CancelReplay" | "DescribeReplay" => {
            let input: crate::archive::ReplayKey = parse(body)?;
            valid(name_valid(&input.replay_name, 64), "Invalid replay name")?;
            if action == "DescribeReplay" {
                Ok(Operation::ArchiveRead(crate::archive::Read::Replay(
                    input.replay_name,
                )))
            } else {
                Ok(Operation::Write(Command::ArchiveAws(
                    crate::archive::Mutation::Cancel {
                        name: input.replay_name,
                        time: now(),
                    },
                )))
            }
        }
        "ListArchives" | "ListReplays" => {
            let input: crate::archive::ListInput = parse(body)?;
            let archives = action == "ListArchives";
            let state_values = if archives {
                [
                    "CREATE_FAILED",
                    "ENABLED",
                    "UPDATING",
                    "UPDATE_FAILED",
                    "CREATING",
                    "DISABLED",
                ]
            } else {
                [
                    "STARTING",
                    "COMPLETED",
                    "CANCELLING",
                    "CANCELLED",
                    "FAILED",
                    "RUNNING",
                ]
            };
            let prefix = prefix(input.name_prefix, if archives { 48 } else { 64 })?;
            if let Some(state) = &input.state
                && !state_values.contains(&state.as_str())
            {
                return Err(Answer::invalid(format!(
                    "1 validation error detected: Value '{state}' at 'state' failed to satisfy constraint: Member must satisfy enum value set: [{}]",
                    state_values.join(", ")
                )));
            }
            let filters = usize::from(!prefix.is_empty())
                + usize::from(input.event_source_arn.is_some())
                + usize::from(input.state.is_some());
            if filters > 1 {
                return Err(Answer::invalid(format!(
                    "At most one filter is allowed for {action}. Use either : State, EventSourceArn, or NamePrefix."
                )));
            }
            let source = input.event_source_arn.unwrap_or_default();
            let state = input.state.unwrap_or_default();
            let page = page(
                &[action, &prefix, &source, &state],
                input.limit,
                input.next_token,
            )?;
            let read = if archives {
                crate::archive::Read::Archives {
                    prefix,
                    source,
                    state,
                    page,
                }
            } else {
                crate::archive::Read::Replays {
                    prefix,
                    source,
                    state,
                    page,
                }
            };
            Ok(Operation::ArchiveRead(read))
        }
        "TestEventPattern" => {
            let input: TestPattern = parse(body)?;
            let pattern = parse_pattern(&input.event_pattern)?;
            let event: Value = serde_json::from_str(&input.event)
                .map_err(|_| Answer::invalid("Event must be valid JSON"))?;
            valid(
                [
                    "id",
                    "account",
                    "source",
                    "time",
                    "region",
                    "resources",
                    "detail-type",
                ]
                .iter()
                .all(|key| event.get(*key).is_some()),
                "Event must include id, account, source, time, region, resources and detail-type",
            )?;
            Ok(Operation::TestPattern(pattern::matches(&pattern, &event)))
        }
        _ => Err(Answer::error(
            400,
            "UnknownOperationException",
            "Unsupported EventBridge operation",
        )),
    }
}

fn publish_entry(
    config: &Config,
    principal: &Principal,
    value: Value,
    time: i64,
) -> Result<(PublishEvent, usize), EntryError> {
    let invalid = |reason: &str| EntryError::new("InvalidArgument", reason);
    let input: EventEntry = serde_json::from_value(value)
        .map_err(|error| EntryError::new("InvalidArgument", error.to_string()))?;
    if input.source.is_empty()
        || input.detail_type.is_empty()
        || input.detail_type.chars().count() > 128
    {
        return Err(invalid(
            "Source and DetailType are required; DetailType can have at most 128 characters",
        ));
    }
    if input.source.starts_with("aws.") {
        return Err(EntryError::new(
            "NotAuthorizedForSourceException",
            "The aws. source namespace is reserved",
        ));
    }
    let bus = config
        .local_bus(&input.event_bus_name)
        .ok_or_else(|| invalid("Expected a local event bus name or ARN"))?;
    if principal
        .publish_buses
        .as_ref()
        .is_some_and(|buses| !buses.contains(&bus))
    {
        return Err(EntryError::new(
            "NotAuthorizedForEventBusException",
            "Event bus is not granted to this publisher",
        ));
    }
    let event_time = model::event_time(
        input
            .time
            .map_or(time, |seconds| (seconds * 1000.0).round() as i64),
    )
    .ok_or_else(|| invalid("Time is outside the supported range"))?;
    let detail: Value = serde_json::from_str(&input.detail)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| EntryError::new("MalformedDetail", "Detail must be a JSON object"))?;
    let size = input.source.len()
        + input.detail_type.len()
        + input.detail.len()
        + input.resources.iter().map(String::len).sum::<usize>()
        + if input.time.is_some() { 14 } else { 0 };
    let id = Uuid::now_v7().to_string();
    let event = json!({
        "id":id,"version":"0","account":config.account_id,"region":config.region,"time":event_time,
        "source":input.source,"detail-type":input.detail_type,"resources":input.resources,"detail":detail
    });
    let event =
        serde_json::value::to_raw_value(&event).map_err(|_| invalid("Could not encode event"))?;
    Ok((PublishEvent { id, bus, event }, size))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryQuery {
    event_id: Option<Uuid>,
    limit: Option<usize>,
    before: Option<String>,
}

async fn deliveries(
    State(app): State<App>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Answer {
    match authenticate(&app, Method::GET, &uri, &headers, &[]) {
        Ok(principal) if principal.publish_buses.is_none() => (),
        Ok(_) => return denied(),
        Err(answer) => return answer,
    }
    let query = match axum::extract::Query::<HistoryQuery>::try_from_uri(&uri) {
        Ok(query) => query.0,
        Err(_) => return Answer::invalid("Invalid delivery history query"),
    };
    let limit = query.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Answer::invalid("limit must be 1 to 100");
    }
    let (time, id) = match query.before {
        None => (i64::MAX, String::new()),
        Some(cursor) => {
            let parsed = cursor.split_once('.').and_then(|(time, id)| {
                let time = time.parse::<i64>().ok()?;
                (id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
                    .then(|| (time, id.to_owned()))
            });
            let Some(parsed) = parsed else {
                return Answer::invalid("Invalid delivery history cursor");
            };
            parsed
        }
    };
    if !app.engine.ready().await {
        return Answer::unavailable();
    }
    let event_id = query.event_id.map(|id| id.to_string());
    app.engine
        .db
        .run(move |db| store::history(db, event_id.as_deref(), limit, time, &id))
        .await
        .unwrap_or_else(db_error)
}

async fn event(
    State(app): State<App>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Answer {
    match authenticate(&app, Method::GET, &uri, &headers, &[]) {
        Ok(principal) if principal.publish_buses.is_none() => (),
        Ok(_) => return denied(),
        Err(answer) => return answer,
    }
    let Ok(id) = Uuid::parse_str(&id) else {
        return Answer::invalid("Invalid event ID");
    };
    if !app.engine.ready().await {
        return Answer::unavailable();
    }
    app.engine
        .db
        .run(move |db| store::event(db, &id.to_string()))
        .await
        .unwrap_or_else(db_error)
}
