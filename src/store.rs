use crate::{
    auth, catalog,
    model::{Target, now},
    pattern,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Database(Arc<Mutex<Connection>>);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS buses (
    name TEXT PRIMARY KEY, arn TEXT NOT NULL UNIQUE, description TEXT, created INTEGER, modified INTEGER, tags TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rules (
    bus TEXT NOT NULL, name TEXT NOT NULL, arn TEXT NOT NULL UNIQUE, account TEXT NOT NULL, pattern TEXT NOT NULL,
    description TEXT, enabled INTEGER NOT NULL, tags TEXT NOT NULL, PRIMARY KEY(bus,name)
);
CREATE INDEX IF NOT EXISTS rules_enabled ON rules(bus,name) WHERE enabled=1;
CREATE TABLE IF NOT EXISTS targets (
    bus TEXT NOT NULL, rule TEXT NOT NULL, id TEXT NOT NULL, arn TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(bus,rule,id)
);
CREATE INDEX IF NOT EXISTS targets_by_arn ON targets(bus,arn,rule);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY, bus TEXT NOT NULL, accepted INTEGER NOT NULL, event TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deliveries (
    id TEXT PRIMARY KEY, event_id TEXT NOT NULL, rule_arn TEXT NOT NULL, accepted INTEGER NOT NULL,
    target TEXT NOT NULL, destination TEXT NOT NULL, available INTEGER NOT NULL, phase INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0, phase_attempts INTEGER NOT NULL DEFAULT 0, lease INTEGER NOT NULL DEFAULT 0,
    dlq_deadline INTEGER, outcome TEXT, finished INTEGER, error TEXT, message_id TEXT, target_error TEXT, retry_condition TEXT
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(available,id) WHERE outcome IS NULL;
CREATE INDEX IF NOT EXISTS deliveries_active ON deliveries(destination,available) WHERE outcome IS NULL AND lease=1;
CREATE INDEX IF NOT EXISTS deliveries_by_event ON deliveries(event_id,id);
CREATE INDEX IF NOT EXISTS deliveries_order ON deliveries(accepted DESC,id DESC);
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT NOT NULL, number INTEGER NOT NULL, phase INTEGER NOT NULL, started INTEGER NOT NULL,
    finished INTEGER, outcome TEXT NOT NULL, error TEXT, PRIMARY KEY(id,number)
);
";

pub const SNAPSHOT_TABLES: &[(&str, &str)] = &[
    ("buses", "name,arn,description,created,modified,tags"),
    (
        "rules",
        "bus,name,arn,account,pattern,description,enabled,tags",
    ),
    ("targets", "bus,rule,id,arn,target"),
    ("events", "id,bus,accepted,event"),
    (
        "deliveries",
        "id,event_id,rule_arn,accepted,target,destination,available,phase,attempts,phase_attempts,lease,dlq_deadline,outcome,finished,error,message_id,target_error,retry_condition",
    ),
    ("attempts", "id,number,phase,started,finished,outcome,error"),
];

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_schema(path, SCHEMA)
    }

    pub fn open_with_schema(path: &Path, schema: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA busy_timeout=5000;")?;
        conn.execute_batch(schema)?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            f(&mut db
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner))
        })
        .await?
    }

    pub fn seed_default(&self, arn: &str) -> Result<()> {
        let db = self.0.lock().unwrap();
        db.execute(
            "INSERT OR IGNORE INTO buses(name,arn,created,modified,tags)
            VALUES('default',?1,NULL,NULL,'[]')",
            [arn],
        )?;
        let saved: String =
            db.query_row("SELECT arn FROM buses WHERE name='default'", [], |r| {
                r.get(0)
            })?;
        ensure!(
            saved == arn,
            "database belongs to a different account or region"
        );
        Ok(())
    }

    pub fn backup(&self, output: &Path) -> Result<()> {
        // VACUUM INTO takes a consistent read transaction, including committed WAL state.
        // Build the backup under a temporary name, sync it, then publish it without overwriting.
        let tmp = output.with_extension(format!("partial-{}", Uuid::new_v4()));
        let result = (|| {
            let source = self.0.lock().unwrap();
            source.execute(
                "VACUUM INTO ?1",
                [tmp.to_str().context("invalid output path")?],
            )?;
            let backup = Connection::open(&tmp)?;
            backup.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA secure_delete=ON; DELETE FROM raft_log; DELETE FROM raft_meta; VACUUM;")?;
            drop(backup);
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::hard_link(&tmp, output)?;
            sync_parent(output)
        })();
        if tmp.exists() {
            std::fs::remove_file(&tmp)?;
        }
        result
    }

    pub fn restore(&self, input: &Path) -> Result<()> {
        ensure!(input.is_file(), "backup file does not exist");
        let mut db = self.0.lock().unwrap();
        let backup = format!(
            "file:{}?mode=ro",
            percent_encoding::utf8_percent_encode(
                input
                    .canonicalize()?
                    .to_str()
                    .context("invalid input path")?,
                percent_encoding::NON_ALPHANUMERIC
            )
        );
        db.execute("ATTACH DATABASE ?1 AS source", [&backup])?;
        let restored = (|| {
            let tx = db.transaction()?;
            for (table, _) in SNAPSHOT_TABLES {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for table in ["raft_log", "raft_meta"] {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for (table, _) in SNAPSHOT_TABLES {
                tx.execute(
                    &format!("INSERT INTO {table} SELECT * FROM source.{table}"),
                    [],
                )?;
            }
            tx.commit()?;
            Ok(())
        })();
        db.execute_batch("DETACH DATABASE source")?;
        restored
    }
}

fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Answer {
    pub status: u16,
    pub body: Value,
}

impl Answer {
    pub fn ok(body: Value) -> Self {
        Self { status: 200, body }
    }
    pub fn error(status: u16, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({"__type":code,"Message":message.into()}),
        }
    }
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::error(400, "ValidationException", msg)
    }
    pub fn missing() -> Self {
        Self::error(400, "ResourceNotFoundException", "Resource does not exist")
    }
    pub fn unavailable() -> Self {
        Self::error(
            503,
            "ServiceUnavailableException",
            "EventBridge leader or durable quorum is unavailable",
        )
    }
}

#[derive(Deserialize, Serialize)]
pub enum Command {
    Catalog(catalog::Mutation),
    Publish {
        time: i64,
        entries: Vec<Result<PublishEvent, EntryError>>,
    },
    Claim {
        time: i64,
        limit: usize,
        per_destination: usize,
    },
    Complete {
        outcome: CompletionReport,
    },
}

impl std::fmt::Debug for Command {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Catalog(_) => "Catalog",
            Self::Publish { .. } => "Publish",
            Self::Claim { .. } => "Claim",
            Self::Complete { .. } => "Complete",
        })
    }
}

#[derive(Deserialize, Serialize)]
pub struct PublishEvent {
    pub id: String,
    pub bus: String,
    pub event: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct EntryError {
    pub error_code: String,
    pub error_message: String,
}

impl EntryError {
    pub fn new(error_code: &str, error_message: impl Into<String>) -> Self {
        let mut error_message = error_message.into();
        error_message.truncate(error_message.floor_char_boundary(512));
        Self {
            error_code: error_code.into(),
            error_message,
        }
    }
}

pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}

pub fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    Ok(serde_json::from_slice(data)?)
}

pub fn apply(tx: &Transaction<'_>, command: Command) -> Result<Answer> {
    match command {
        Command::Catalog(mutation) => catalog::write(tx, mutation),
        Command::Publish { time, entries } => publish(tx, time, entries),
        Command::Claim {
            time,
            limit,
            per_destination,
        } => Ok(Answer::ok(serde_json::to_value(claim(
            tx,
            time,
            limit,
            per_destination,
        )?)?)),
        Command::Complete { outcome } => {
            complete(tx, outcome)?;
            Ok(Answer::ok(json!({})))
        }
    }
}

fn publish(
    tx: &Transaction<'_>,
    time: i64,
    entries: Vec<Result<PublishEvent, EntryError>>,
) -> Result<Answer> {
    let mut responses = Vec::with_capacity(entries.len());
    let mut failures = 0;
    let mut active_rules = tx.prepare_cached(
        "SELECT arn,name,pattern FROM rules WHERE bus=?1 AND enabled=1 ORDER BY name",
    )?;
    let mut targets = tx
        .prepare_cached("SELECT id,arn,target FROM targets WHERE bus=?1 AND rule=?2 ORDER BY id")?;
    for entry in entries {
        let entry = match entry {
            Err(error) => {
                failures += 1;
                responses.push(serde_json::to_value(error)?);
                continue;
            }
            Ok(entry) => entry,
        };
        tx.execute(
            "INSERT INTO events VALUES(?1,?2,?3,?4)",
            params![entry.id, entry.bus, time, entry.event.to_string()],
        )?;
        let mut rules = active_rules.query([&entry.bus])?;
        while let Some(rule) = rules.next()? {
            let pattern: Value = serde_json::from_str(&rule.get::<_, String>(2)?)?;
            if !pattern::matches(&pattern, &entry.event) {
                continue;
            }
            let rule_arn: String = rule.get(0)?;
            let rule_name: String = rule.get(1)?;
            let mut rule_targets = targets.query(params![entry.bus, rule_name])?;
            while let Some(target) = rule_targets.next()? {
                let target_id: String = target.get(0)?;
                let destination: String = target.get(1)?;
                let target_document: String = target.get(2)?;
                let id = auth::digest(format!("{}\0{rule_arn}\0{target_id}", entry.id).as_bytes());
                tx.execute("INSERT INTO deliveries(id,event_id,rule_arn,accepted,target,destination,available)
                    VALUES(?1,?2,?3,?4,?5,?6,?4)",
                    params![id,entry.id,rule_arn,time,target_document,destination])?;
            }
        }
        responses.push(json!({"EventId":entry.id}));
    }
    Ok(Answer::ok(
        json!({"Entries":responses,"FailedEntryCount":failures}),
    ))
}

#[derive(Deserialize, Serialize)]
pub struct Work {
    pub id: String,
    pub event_id: String,
    pub rule_arn: String,
    pub event: Value,
    pub target: Target,
    pub attempt: u32,
    pub phase_attempt: u32,
    pub dead_letter: bool,
    pub target_error: Option<String>,
    pub retry_condition: Option<String>,
    pub deadline: i64,
}

#[derive(Deserialize, Serialize)]
pub struct CompletionReport {
    pub id: String,
    pub attempt: u32,
    pub time: i64,
    pub result: DeliveryResult,
}

#[derive(Deserialize, Serialize)]
pub enum DeliveryResult {
    Accepted { message_id: String },
    Retry { error: String, uncertain: bool },
    Reject { error: String },
    Expired,
}

struct Delivery {
    id: String,
    event_id: String,
    rule_arn: String,
    accepted: i64,
    target: Target,
    phase: u32,
    attempts: u32,
    phase_attempts: u32,
    lease: bool,
    dlq_deadline: Option<i64>,
    error: Option<String>,
    target_error: Option<String>,
    retry_condition: Option<String>,
}

const DELIVERY_COLUMNS: &str = "id,event_id,rule_arn,accepted,target,phase,attempts,phase_attempts,lease,dlq_deadline,error,target_error,retry_condition";
const SEND_LEASE_MS: i64 = 15_000;
const MAX_DLQ_ATTEMPTS: u32 = 12;

impl Delivery {
    fn deadline(&self) -> i64 {
        self.dlq_deadline.unwrap_or_else(|| {
            self.accepted
                + i64::from(
                    self.target
                        .retry_policy
                        .and_then(|p| p.maximum_event_age_in_seconds)
                        .unwrap_or(86_400),
                ) * 1000
        })
    }

    fn max_attempts(&self) -> u32 {
        if self.phase == 0 {
            self.target
                .retry_policy
                .and_then(|p| p.maximum_retry_attempts)
                .unwrap_or(185)
                + 1
        } else {
            MAX_DLQ_ATTEMPTS
        }
    }
}

fn read_delivery(r: &rusqlite::Row<'_>) -> rusqlite::Result<Delivery> {
    let target: String = r.get(4)?;
    Ok(Delivery {
        id: r.get(0)?,
        event_id: r.get(1)?,
        rule_arn: r.get(2)?,
        accepted: r.get(3)?,
        target: serde_json::from_str(&target).map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, Box::new(err))
        })?,
        phase: r.get(5)?,
        attempts: r.get(6)?,
        phase_attempts: r.get(7)?,
        lease: r.get(8)?,
        dlq_deadline: r.get(9)?,
        error: r.get(10)?,
        target_error: r.get(11)?,
        retry_condition: r.get(12)?,
    })
}

const OPEN_SLOTS: &str = "(?2 - (SELECT count(*) FROM deliveries AS active
    WHERE active.destination=d.destination AND active.outcome IS NULL AND active.lease=1 AND active.available>?1))";

pub async fn has_work(db: &Database, per_destination: usize) -> Result<bool> {
    db.run(move |db| {
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM deliveries d
            WHERE d.outcome IS NULL AND d.available <= ?1 AND {OPEN_SLOTS} > 0)"
        );
        Ok(db.query_row(&sql, params![now(), per_destination], |r| r.get(0))?)
    })
    .await
}

fn claim(
    tx: &Transaction<'_>,
    time: i64,
    limit: usize,
    per_destination: usize,
) -> Result<Vec<Work>> {
    // Interleave ready destinations and cap active leases per ARN so a deep retry backlog
    // for one destination cannot consume the entire pool.
    let sql = format!(
        "SELECT {DELIVERY_COLUMNS} FROM (
        SELECT d.*, row_number() OVER (PARTITION BY destination ORDER BY available,id) AS rank,
        {OPEN_SLOTS} AS slots FROM deliveries d
        WHERE outcome IS NULL AND available<=?1 AND {OPEN_SLOTS}>0
    ) WHERE rank<=slots ORDER BY rank,available,id LIMIT ?3"
    );
    let mut stmt = tx.prepare_cached(&sql)?;
    let candidates = stmt
        .query_map(params![time, per_destination, limit], read_delivery)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut work = Vec::new();
    for mut run in candidates {
        if run.lease {
            let reason = "Previous attempt lost its lease; destination acceptance is unknown";
            tx.execute("UPDATE attempts SET finished=?1,outcome='unknown',error=?2 WHERE id=?3 AND number=?4",
                params![time,reason,run.id,run.attempts])?;
            run.error = Some(reason.into());
        }
        if time >= run.deadline() || run.phase_attempts >= run.max_attempts() {
            let expired = time >= run.deadline();
            let reason = run.error.as_deref().unwrap_or("Maximum event age elapsed");
            exhausted(
                tx,
                &run,
                time,
                Some(if expired {
                    "MaximumEventAgeInSeconds"
                } else {
                    "MaximumRetryAttempts"
                }),
                reason,
            )?;
            continue;
        }
        let attempt = run.attempts + 1;
        let phase_attempt = run.phase_attempts + 1;
        tx.execute(
            "INSERT INTO attempts VALUES(?1,?2,?3,?4,NULL,'in_flight',NULL)",
            params![run.id, attempt, run.phase, time],
        )?;
        tx.execute("UPDATE deliveries SET available=?1,attempts=?2,phase_attempts=?3,lease=1,error=?4 WHERE id=?5",
            params![time+SEND_LEASE_MS,attempt,phase_attempt,run.error,run.id])?;
        let deadline = run.deadline().min(time + SEND_LEASE_MS - 1000);
        let body: String = tx.query_row(
            "SELECT event FROM events WHERE id=?1",
            [&run.event_id],
            |r| r.get(0),
        )?;
        work.push(Work {
            id: run.id,
            event_id: run.event_id,
            rule_arn: run.rule_arn,
            event: serde_json::from_str(&body)?,
            target: run.target,
            attempt,
            phase_attempt,
            dead_letter: run.phase == 1,
            target_error: run.target_error,
            retry_condition: run.retry_condition,
            deadline,
        });
    }
    Ok(work)
}

fn complete(tx: &Transaction<'_>, report: CompletionReport) -> Result<()> {
    let run = tx.query_row(&format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE id=?1 AND outcome IS NULL AND lease=1 AND attempts=?2"),
        params![report.id,report.attempt], read_delivery).optional()?;
    let Some(run) = run else { return Ok(()) };
    let (outcome, error) = match &report.result {
        DeliveryResult::Accepted { .. } => ("accepted", None),
        DeliveryResult::Retry { error, uncertain } => (
            if *uncertain { "unknown" } else { "retryable" },
            Some(error.as_str()),
        ),
        DeliveryResult::Reject { error } => ("rejected", Some(error.as_str())),
        DeliveryResult::Expired => ("expired", Some("Delivery deadline elapsed before send")),
    };
    tx.execute(
        "UPDATE attempts SET finished=max(?1,started),outcome=?2,error=?3 WHERE id=?4 AND number=?5",
        params![report.time, outcome, error, run.id, report.attempt],
    )?;
    match &report.result {
        DeliveryResult::Accepted { message_id } => finish(
            tx,
            &run,
            report.time,
            if run.phase == 0 {
                "delivered"
            } else {
                "dead_lettered"
            },
            if run.phase == 0 {
                run.error.as_deref()
            } else {
                run.target_error.as_deref()
            },
            Some(message_id),
        ),
        DeliveryResult::Retry { error, .. }
            if run.phase_attempts < run.max_attempts() && report.time < run.deadline() =>
        {
            let delay = (1000_i64 << run.phase_attempts.saturating_sub(1).min(8)).min(60_000);
            let jitter = i64::from_str_radix(&run.id[..4], 16).unwrap_or(0) % (delay / 4 + 1);
            let available = (report.time + delay + jitter).min(run.deadline());
            tx.execute(
                "UPDATE deliveries SET available=?1,lease=0,error=?2 WHERE id=?3",
                params![available, error, run.id],
            )?;
            Ok(())
        }
        DeliveryResult::Retry { error, .. } => exhausted(
            tx,
            &run,
            report.time,
            Some(if report.time >= run.deadline() {
                "MaximumEventAgeInSeconds"
            } else {
                "MaximumRetryAttempts"
            }),
            error,
        ),
        DeliveryResult::Reject { error } => exhausted(tx, &run, report.time, None, error),
        DeliveryResult::Expired => exhausted(
            tx,
            &run,
            report.time,
            Some("MaximumEventAgeInSeconds"),
            error.unwrap(),
        ),
    }
}

fn exhausted(
    tx: &Transaction<'_>,
    run: &Delivery,
    time: i64,
    condition: Option<&str>,
    error: &str,
) -> Result<()> {
    if run.phase == 0
        && let Some(dlq) = &run.target.dead_letter_config
    {
        tx.execute("UPDATE deliveries SET phase=1,available=?1,phase_attempts=0,lease=0,dlq_deadline=?2,error=?3,target_error=?3,retry_condition=?4,destination=?6 WHERE id=?5",
            params![time,time + 86_400_000,error,condition,run.id,dlq.arn])?;
        return Ok(());
    }
    let outcome = if run.phase == 1 {
        "dead_letter_failed"
    } else if condition == Some("MaximumEventAgeInSeconds") {
        "expired"
    } else {
        "failed"
    };
    finish(tx, run, time, outcome, Some(error), None)
}

fn finish(
    tx: &Transaction<'_>,
    run: &Delivery,
    time: i64,
    outcome: &str,
    error: Option<&str>,
    message_id: Option<&str>,
) -> Result<()> {
    tx.execute(
        "UPDATE deliveries SET lease=0,outcome=?1,finished=max(?2,accepted),error=?3,message_id=?4 WHERE id=?5",
        params![outcome, time, error, message_id, run.id],
    )?;
    Ok(())
}

pub fn history(
    db: &Connection,
    event_id: Option<&str>,
    limit: usize,
    time: i64,
    id: &str,
) -> Result<Answer> {
    let sql = format!(
        "SELECT id,event_id,rule_arn,accepted,target,destination,available,phase,attempts,lease,outcome,finished,error,message_id,target_error,retry_condition
         FROM deliveries WHERE (accepted,id)<(?1,?2) {}
         ORDER BY accepted DESC,id DESC LIMIT ?3", if event_id.is_some() { "AND event_id=?4" } else { "" }
    );
    let mut stmt = db.prepare_cached(&sql)?;
    let mut rows = match event_id {
        Some(event_id) => stmt.query(params![time, id, limit + 1, event_id])?,
        None => stmt.query(params![time, id, limit + 1])?,
    };
    let mut items = Vec::new();
    let mut cursor = None;
    let mut attempts = db.prepare_cached("SELECT number,phase,started,finished,outcome,error FROM attempts WHERE id=?1 ORDER BY number")?;
    while let Some(r) = rows.next()? {
        if items.len() == limit {
            let last: &Value = items.last().expect("positive history page size");
            cursor = Some(format!(
                "{}.{}",
                last["accepted_at_ms"],
                last["delivery_id"].as_str().expect("string ID")
            ));
            break;
        }
        let id: String = r.get(0)?;
        let target: Target = serde_json::from_str(&r.get::<_, String>(4)?)?;
        let phase = phase_name(r.get(7)?);
        let lease: bool = r.get(9)?;
        let outcome: Option<String> = r.get(10)?;
        let attempts = attempts
            .query_map([&id], |attempt| {
                Ok(json!({
                    "number":attempt.get::<_,u32>(0)?,
                    "phase":phase_name(attempt.get(1)?),
                    "started_at_ms":attempt.get::<_,i64>(2)?,
                    "finished_at_ms":attempt.get::<_,Option<i64>>(3)?,
                    "outcome":attempt.get::<_,String>(4)?,
                    "error":attempt.get::<_,Option<String>>(5)?,
                }))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        items.push(json!({
            "delivery_id":id,"event_id":r.get::<_,String>(1)?,"rule_arn":r.get::<_,String>(2)?,
            "accepted_at_ms":r.get::<_,i64>(3)?,"target_id":target.id,"target_arn":target.arn,
            "destination_arn":r.get::<_,String>(5)?,"available_at_ms":r.get::<_,i64>(6)?,
            "phase":phase,"attempt_count":r.get::<_,u32>(8)?,"attempts":attempts,
            "outcome":outcome.as_deref().unwrap_or(if lease {"in_flight"} else {"pending"}),
            "finished_at_ms":r.get::<_,Option<i64>>(11)?,"error":r.get::<_,Option<String>>(12)?,
            "destination_message_id":r.get::<_,Option<String>>(13)?,"target_error":r.get::<_,Option<String>>(14)?,
            "retry_condition":r.get::<_,Option<String>>(15)?,
        }));
    }
    Ok(Answer::ok(json!({"deliveries":items,"before":cursor})))
}

fn phase_name(phase: u32) -> &'static str {
    if phase == 0 { "target" } else { "dead_letter" }
}

pub fn event(db: &Connection, id: &str) -> Result<Answer> {
    let record = db
        .query_row(
            "SELECT bus,accepted,event FROM events WHERE id=?1",
            [id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((bus, accepted, raw)) = record else {
        return Ok(Answer::missing());
    };
    let event: Value = serde_json::from_str(&raw)?;
    Ok(Answer::ok(
        json!({"bus":bus,"accepted_at_ms":accepted,"event":event}),
    ))
}

pub async fn metrics(db: &Database) -> Result<String> {
    db.run(|db| {
        let accepted: i64 = db.query_row("SELECT count(*) FROM events", [], |r| r.get(0))?;
        let mut stmt = db.prepare_cached(
            "SELECT coalesce(outcome,'pending'),count(*) FROM deliveries GROUP BY outcome",
        )?;
        let outcomes = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        let mut text = format!("weeny_eventbridge_accepted_events {accepted}\n");
        for row in outcomes {
            let (outcome, count) = row?;
            text.push_str(&format!(
                "weeny_eventbridge_deliveries{{outcome=\"{outcome}\"}} {count}\n"
            ));
        }
        let oldest: Option<i64> = db.query_row(
            "SELECT min(available) FROM deliveries WHERE outcome IS NULL",
            [],
            |r| r.get(0),
        )?;
        let overdue = oldest.map_or(0, |time| (now() - time).max(0));
        text.push_str(&format!(
            "weeny_eventbridge_oldest_due_seconds {}\n",
            overdue as f64 / 1000.0
        ));
        Ok(text)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(tx: &Transaction<'_>, arn: &str, time: i64) -> String {
        let event_id = Uuid::new_v4().to_string();
        tx.execute(
            "INSERT INTO events VALUES (?1,'default',?2,'{}')",
            params![event_id, time],
        )
        .unwrap();
        let mut target = json!({
            "Id":"invoice","Arn":arn,
            "RetryPolicy":{"MaximumRetryAttempts":1,"MaximumEventAgeInSeconds":60},
        });
        if arn == "failing" {
            target["DeadLetterConfig"] = json!({"Arn":"dead-letter"});
        }
        let id = auth::digest(event_id.as_bytes());
        tx.execute(
            "INSERT INTO deliveries(id,event_id,rule_arn,accepted,target,destination,available)
            VALUES (?1,?2,'rule',?3,?4,?5,?3)",
            params![id, event_id, time, target.to_string(), arn],
        )
        .unwrap();
        id
    }

    #[test]
    fn elapsed_age_and_a_saturated_destination_do_not_block_other_work() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        let failing = pending(&tx, "failing", 100);
        pending(&tx, "failing", 101);
        let healthy = pending(&tx, "healthy", 102);
        assert_eq!(claim(&tx, 101, 8, 1).unwrap()[0].id, failing);
        let claimed = claim(&tx, 102, 8, 1).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, healthy);

        let expired = pending(&tx, "other", 103);
        let work = claim(&tx, 60_103, 8, 1).unwrap();
        assert!(work.iter().all(|item| item.id != expired));
        let row = tx
            .query_row(
                "SELECT outcome,attempts FROM deliveries WHERE id=?1",
                [&expired],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
            )
            .unwrap();
        assert_eq!(row, ("expired".into(), 0));
    }

    #[test]
    fn exhausted_retry_moves_to_dlq_with_the_original_delivery_id() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        let id = pending(&tx, "failing", 100);
        for time in [100, 2_000] {
            let work = claim(&tx, time, 8, 1).unwrap().pop().unwrap();
            assert!(!work.dead_letter);
            assert_eq!(work.id, id);
            complete(
                &tx,
                CompletionReport {
                    id: work.id,
                    attempt: work.attempt,
                    time: time + 10,
                    result: DeliveryResult::Retry {
                        error: "offline".into(),
                        uncertain: false,
                    },
                },
            )
            .unwrap();
            if time == 100 {
                assert!(claim(&tx, 500, 8, 1).unwrap().is_empty());
            }
        }
        let work = claim(&tx, 2_011, 8, 1).unwrap().pop().unwrap();
        assert!(work.dead_letter);
        assert_eq!(work.id, id);
        assert_eq!(work.attempt, 3);
        assert_eq!(
            work.retry_condition.as_deref(),
            Some("MaximumRetryAttempts")
        );
    }
}
