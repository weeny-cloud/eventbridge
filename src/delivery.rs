use crate::{
    auth,
    cluster::Engine,
    model::{self, Config},
    store::{self, Applied, Command, CompletionReport, DeliveryResult, Work},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

pub async fn run(engine: Engine, config: Arc<Config>, client: reqwest::Client, concurrency: usize) {
    let mut workers = JoinSet::new();
    let per_destination = concurrency / 2;
    let mut outcomes = Vec::with_capacity(concurrency);
    loop {
        while let Some(result) = workers.try_join_next() {
            collect(result, &mut outcomes);
        }
        let capacity = concurrency - workers.len();
        if capacity > 0
            && engine.may_dispatch()
            && (!outcomes.is_empty()
                || store::has_work(&engine.db, per_destination)
                    .await
                    .unwrap_or(false))
        {
            // Commit all observed receipts and reserve replacement work in a single log entry.
            // If leadership changes, any uncommitted receipts are recovered by lease expiry.
            let answer = engine
                .apply_command(Command::Dispatch {
                    outcomes: std::mem::take(&mut outcomes),
                    time: model::now(),
                    limit: capacity,
                    per_destination,
                })
                .await;
            if let Applied::Dispatch(work) = answer
                && !work.is_empty()
            {
                for job in work {
                    let client = client.clone();
                    let config = config.clone();
                    workers.spawn(async move {
                        let result = send(&client, &config, &job).await;
                        CompletionReport {
                            id: job.id,
                            attempt: job.attempt,
                            time: model::now(),
                            result,
                        }
                    });
                }
                continue;
            }
        } else if !engine.may_dispatch() {
            outcomes.clear();
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(50)) => {},
            _ = engine.delivery_ready.notified() => {},
            Some(result) = workers.join_next() => collect(result,&mut outcomes),
        }
    }
}

fn collect(
    result: Result<CompletionReport, tokio::task::JoinError>,
    outcomes: &mut Vec<CompletionReport>,
) {
    match result {
        Ok(outcome) => outcomes.push(outcome),
        Err(error) => eprintln!("Delivery worker exited: {error}"),
    }
}

async fn send(client: &reqwest::Client, config: &Config, job: &Work) -> DeliveryResult {
    if job.dead_letter {
        let arn = &job
            .target
            .dead_letter_config
            .as_ref()
            .expect("dead-letter phase has a destination")
            .arn;
        return send_sqs(client, config, job, arn, job.event.to_string(), None).await;
    }
    if let Some(bus) = config.target_bus(&job.target.arn) {
        return DeliveryResult::ForwardAwsV2 { bus };
    }
    let Some(body) = job.target.render(&job.event, &job.rule_arn, job.accepted) else {
        return rejected("Target input could not be rendered for this event");
    };
    if job.target.arn.starts_with("arn:aws:sqs:") {
        let group = match job.target.message_group(&job.event) {
            Ok(group) => group,
            Err(error) => return rejected(error),
        };
        return send_sqs(client, config, job, &job.target.arn, body, group).await;
    }
    if let Some(target) = config.process_targets.get(&job.target.arn) {
        if body.len() > 512 * 1024 {
            return rejected("Rendered worker input exceeds the delivery limit");
        }
        let Some(timeout) = request_timeout(job) else {
            return DeliveryResult::Expired;
        };
        let id = store::derived_id("process", &job.id);
        let mut url = target.worker_url.clone();
        url.set_path(&format!("/v1/runs/{id}"));
        return match client
            .post(url)
            .bearer_auth(&target.token)
            .json(&json!({"job":target.job,"input":body}))
            .timeout(timeout)
            .send()
            .await
        {
            Ok(response) if response.status() == reqwest::StatusCode::ACCEPTED => {
                DeliveryResult::Accepted { message_id: id }
            }
            Ok(response) => service_failure("Process worker", response.status(), ""),
            Err(error) => transport_error("Process worker", &error),
        };
    }
    let Some(target) = config.https_targets.get(&job.target.arn) else {
        return rejected("Destination binding is no longer configured");
    };
    let request = client
        .post(target.url.clone())
        .header("content-type", "application/json")
        .header("x-weeny-event-id", &job.event_id)
        .header("x-weeny-delivery-id", &job.id)
        .body(body);
    let request = if let Some(token) = &target.bearer_token {
        request.bearer_auth(token)
    } else {
        request
    };
    let Some(timeout) = request_timeout(job) else {
        return DeliveryResult::Expired;
    };
    match request.timeout(timeout).send().await {
        Ok(response) if response.status().is_success() => DeliveryResult::Accepted {
            message_id: job.id.clone(),
        },
        Ok(response) => service_failure("HTTPS destination", response.status(), ""),
        Err(error) => transport_error("HTTPS destination", &error),
    }
}

fn request_timeout(job: &Work) -> Option<Duration> {
    let remaining = job.deadline - model::now();
    (remaining > 0).then(|| Duration::from_millis((remaining as u64).min(5000)))
}

fn transport_error(label: &str, err: &reqwest::Error) -> DeliveryResult {
    if err.is_connect() {
        return retry(&format!("Could not connect to {label}"), false);
    }
    if err.is_timeout() {
        return retry(&format!("{label} request timed out"), true);
    }
    retry(&format!("{label} HTTP transport failed"), true)
}

async fn send_sqs(
    client: &reqwest::Client,
    config: &Config,
    job: &Work,
    arn: &str,
    body: String,
    group: Option<&str>,
) -> DeliveryResult {
    let Some(queue) = config.queues.get(arn) else {
        return rejected("SQS destination binding is no longer configured");
    };
    if arn.ends_with(".fifo") && !queue.content_based_deduplication {
        return rejected("FIFO content-based deduplication is no longer configured");
    }
    let Ok((region, _, _)) = model::queue_arn(arn) else {
        return rejected("Invalid saved SQS ARN");
    };
    let mut endpoint = queue.url.clone();
    endpoint.set_path("/");
    let wire = message(job, queue.url.as_str(), body, group);
    let body = wire.to_string().into_bytes();
    let Ok(headers) = auth::sign_queue(&endpoint, &queue.credentials, region, "SendMessage", &body)
    else {
        return rejected("Invalid outgoing SQS credentials");
    };
    let Some(timeout) = request_timeout(job) else {
        return DeliveryResult::Expired;
    };
    let response = match client
        .post(endpoint)
        .headers(headers)
        .body(body)
        .timeout(timeout)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => return transport_error("SQS", &error),
    };
    let status = response.status();
    let code_header = response
        .headers()
        .get("x-amzn-errortype")
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned);
    let body = read_sqs_response(response).await;
    if status.is_success() {
        return match body
            .as_ref()
            .and_then(|v| v["MessageId"].as_str())
            .filter(|id| !id.is_empty() && id.len() <= 128)
        {
            Some(id) => DeliveryResult::Accepted {
                message_id: id.into(),
            },
            None => retry("SQS success response lacked a message ID", true),
        };
    }
    let raw = code_header
        .as_deref()
        .or_else(|| body.as_ref().and_then(|v| v["__type"].as_str()))
        .unwrap_or_default();
    let code = raw
        .rsplit('#')
        .next()
        .unwrap_or_default()
        .split(':')
        .next()
        .unwrap_or_default();
    service_failure("SQS", status, code)
}

async fn read_sqs_response(mut response: reqwest::Response) -> Option<Value> {
    const MAX_RESPONSE: usize = 64 * 1024;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if body.len() + chunk.len() > MAX_RESPONSE {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).ok()
}

fn service_failure(label: &str, status: reqwest::StatusCode, code: &str) -> DeliveryResult {
    let code = if !code.is_empty()
        && code.len() <= 80
        && code
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_'))
    {
        format!(" ({code})")
    } else {
        String::new()
    };
    let error = format!("{label} returned HTTP {}{code}", status.as_u16());
    if status.is_server_error() || status.as_u16() == 408 {
        retry(&error, true)
    } else if status.as_u16() == 429
        || error.ends_with("(RequestThrottled)")
        || error.ends_with("(ThrottlingException)")
    {
        retry(&error, false)
    } else {
        rejected(&error)
    }
}

fn retry(error: &str, uncertain: bool) -> DeliveryResult {
    DeliveryResult::Retry {
        error: error.into(),
        uncertain,
    }
}

fn rejected(error: &str) -> DeliveryResult {
    DeliveryResult::Reject {
        error: error.into(),
    }
}

fn string_attribute(value: &str) -> Value {
    json!({"DataType":"String","StringValue":value})
}

fn message(job: &Work, queue_url: &str, body: String, group: Option<&str>) -> Value {
    let mut wire = json!({"QueueUrl":queue_url,"MessageBody":body,"MessageAttributes":{
        "WeenyDeliveryId":string_attribute(&job.id),
        "WeenyEventId":string_attribute(&job.event_id),
    }});
    if job.dead_letter {
        let attrs = &mut wire["MessageAttributes"];
        let error = job
            .target_error
            .as_deref()
            .unwrap_or("Target delivery failed");
        let code = error
            .rsplit_once(" (")
            .and_then(|(_, code)| code.strip_suffix(')'))
            .unwrap_or("ERROR_FROM_TARGET");
        attrs["RULE_ARN"] = string_attribute(&job.rule_arn);
        attrs["TARGET_ARN"] = string_attribute(&job.target.arn);
        attrs["ERROR_CODE"] = string_attribute(code);
        attrs["ERROR_MESSAGE"] = string_attribute(error);
        if let Some(reason) = &job.retry_condition {
            attrs["EXHAUSTED_RETRY_CONDITION"] = string_attribute(reason);
        }
        attrs["RETRY_ATTEMPTS"] = string_attribute(
            &job.attempt
                .saturating_sub(job.phase_attempt)
                .saturating_sub(1)
                .to_string(),
        );
    } else if let Some(group) = group {
        wire["MessageGroupId"] = json!(group);
    }
    wire
}
