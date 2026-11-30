use crate::{
    auth, catalog,
    model::{Target, now},
    pattern::{self, MatchMode},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Database(Arc<Mutex<Connection>>);

pub(crate) const SCHEMA: &str = "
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
DROP INDEX IF EXISTS deliveries_due;
CREATE INDEX IF NOT EXISTS deliveries_active ON deliveries(destination,available) WHERE outcome IS NULL AND lease=1;
CREATE INDEX IF NOT EXISTS deliveries_destination_due ON deliveries(destination,available,id) WHERE outcome IS NULL;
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
        Self::open_with_schema(
            path,
            &format!("{SCHEMA} {} {}", crate::archive::SCHEMA, attempt_views()),
        )
    }

    pub fn open_with_schema(path: &Path, schema: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA busy_timeout=5000;")?;
        conn.execute_batch(schema)?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    pub fn open_reader(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || db.with_connection(f)).await?
    }

    pub(crate) fn with_connection<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T>,
    ) -> Result<T> {
        f(&mut self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    pub fn prepare_history_retention(&self) -> Result<()> {
        self.with_connection(|db| {
            db.execute_batch(
                "CREATE INDEX IF NOT EXISTS events_by_age ON events(accepted,id);
                 CREATE INDEX IF NOT EXISTS archive_events_by_event ON archive_events(event_id);",
            )?;
            Ok(())
        })
    }

    pub fn start_checkpoints(&self, path: &Path) -> Result<std::sync::mpsc::Sender<()>> {
        let checkpoint = Connection::open(path)?;
        checkpoint.execute_batch("PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;")?;
        // Keep SQLite's automatic checkpoint as a backstop if the worker cannot keep up.
        self.0
            .lock()
            .unwrap()
            .execute_batch("PRAGMA wal_autocheckpoint=4096;")?;
        let (stop, shutdown) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("wal-checkpoint".into())
            .spawn(move || {
                let mut previous = None;
                while shutdown.recv_timeout(std::time::Duration::from_millis(150))
                    == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                {
                    let result = (|| -> rusqlite::Result<()> {
                        let version: i64 =
                            checkpoint.query_row("PRAGMA data_version", [], |r| r.get(0))?;
                        if previous != Some(version) {
                            let (busy, frames, copied): (i64, i64, i64) = checkpoint.query_row(
                                "PRAGMA wal_checkpoint(PASSIVE)",
                                [],
                                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                            )?;
                            if busy == 0 && frames == copied {
                                previous = Some(version);
                            }
                        }
                        Ok(())
                    })();
                    if let Err(error) = result {
                        eprintln!("WAL checkpoint failed: {error}");
                    }
                }
            })?;
        Ok(stop)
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
            backup.execute_batch("INSERT INTO attempts SELECT * FROM implicit_attempts;")?;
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
            for (table, _) in SNAPSHOT_TABLES.iter().chain(crate::archive::TABLES) {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for table in ["raft_log", "raft_meta"] {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for (table, _) in SNAPSHOT_TABLES.iter().chain(crate::archive::TABLES) {
                if crate::archive::TABLES.iter().any(|(name,_)| name == table)
                    && !tx.query_row("SELECT EXISTS(SELECT 1 FROM source.sqlite_master WHERE type='table' AND name=?1)", [table], |r| r.get::<_,bool>(0))? {
                    continue;
                }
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delivery_ready: bool,
}

impl Answer {
    pub fn ok(body: Value) -> Self {
        Self {
            status: 200,
            body,
            delivery_ready: false,
        }
    }
    pub fn error(status: u16, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            delivery_ready: false,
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
    Archive(crate::archive::Mutation),
    ArchiveAws(crate::archive::Mutation),
    ArchiveAwsV2(crate::archive::Mutation),
    Publish(PublishBatch),
    PublishGroup(Vec<PublishBatch>),
    PublishAws(PublishBatch),
    PublishGroupAws(Vec<PublishBatch>),
    PublishAwsV2(PublishBatch),
    PublishGroupAwsV2(Vec<PublishBatch>),
    Claim {
        time: i64,
        limit: usize,
        per_destination: usize,
    },
    Dispatch {
        outcomes: Vec<CompletionReport>,
        time: i64,
        limit: usize,
        per_destination: usize,
    },
    Complete {
        outcome: CompletionReport,
    },
    PruneHistory {
        before: i64,
        ids: Vec<String>,
        expiry: Option<crate::retention::ArchiveExpiry>,
    },
}

impl std::fmt::Debug for Command {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Catalog(_) => "Catalog",
            Self::Archive(_) | Self::ArchiveAws(_) | Self::ArchiveAwsV2(_) => "Archive",
            Self::Publish(_) | Self::PublishAws(_) | Self::PublishAwsV2(_) => "Publish",
            Self::PublishGroup(_) | Self::PublishGroupAws(_) | Self::PublishGroupAwsV2(_) => {
                "PublishGroup"
            }
            Self::Claim { .. } => "Claim",
            Self::Dispatch { .. } => "Dispatch",
            Self::Complete { .. } => "Complete",
            Self::PruneHistory { .. } => "PruneHistory",
        })
    }
}

#[derive(Deserialize, Serialize)]
pub struct PublishBatch {
    pub time: i64,
    pub entries: Vec<Result<PublishEvent, EntryError>>,
}

#[derive(Deserialize, Serialize)]
pub struct PublishEvent {
    pub id: String,
    pub bus: String,
    pub event: Box<serde_json::value::RawValue>,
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

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum Applied {
    Api(Answer),
    Group(Vec<Answer>),
    Dispatch(Vec<Work>),
}

impl Applied {
    pub fn into_answer(self) -> Answer {
        match self {
            Self::Api(answer) => answer,
            _ => Answer::unavailable(),
        }
    }
}

// Ingress already validates each Detail as a standalone JSON object. Keep the
// same depth budget when reading that value inside its stored envelope.
pub fn decode_event(raw: &str) -> serde_json::Result<Value> {
    match serde_json::from_str(raw) {
        Ok(event) => Ok(event),
        Err(_) => {
            let fields: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
                serde_json::from_str(raw)?;
            fields
                .into_iter()
                .map(|(name, field)| Ok((name, serde_json::from_str(field.get())?)))
                .collect::<serde_json::Result<serde_json::Map<_, _>>>()
                .map(Value::Object)
        }
    }
}

pub fn apply(tx: &Transaction<'_>, command: Command) -> Result<Applied> {
    match command {
        Command::PruneHistory {
            before,
            ids,
            expiry,
        } => crate::retention::prune(tx, before, &ids, expiry).map(Applied::Api),
        Command::Catalog(mutation) => catalog::write(tx, mutation).map(Applied::Api),
        Command::Archive(mutation) => {
            crate::archive::write(tx, mutation, MatchMode::Legacy).map(Applied::Api)
        }
        Command::ArchiveAws(mutation) => {
            crate::archive::write(tx, mutation, MatchMode::Aws).map(Applied::Api)
        }
        Command::ArchiveAwsV2(mutation) => {
            crate::archive::write(tx, mutation, MatchMode::AwsNumeric).map(Applied::Api)
        }
        Command::Publish(batch) => publish(tx, batch, MatchMode::Legacy).map(Applied::Api),
        Command::PublishAws(batch) => publish(tx, batch, MatchMode::Aws).map(Applied::Api),
        Command::PublishAwsV2(batch) => publish(tx, batch, MatchMode::AwsNumeric).map(Applied::Api),
        Command::PublishGroup(batches) => publish_group(tx, batches, MatchMode::Legacy),
        Command::PublishGroupAws(batches) => publish_group(tx, batches, MatchMode::Aws),
        Command::PublishGroupAwsV2(batches) => publish_group(tx, batches, MatchMode::AwsNumeric),
        Command::Claim {
            time,
            limit,
            per_destination,
        } => Ok(Applied::Dispatch(claim(tx, time, limit, per_destination)?)),
        Command::Dispatch {
            outcomes,
            time,
            limit,
            per_destination,
        } => {
            for outcome in outcomes {
                complete(tx, outcome)?;
            }
            Ok(Applied::Dispatch(claim(tx, time, limit, per_destination)?))
        }
        Command::Complete { outcome } => {
            complete(tx, outcome)?;
            Ok(Applied::Api(Answer::ok(json!({}))))
        }
    }
}

fn publish_group(
    tx: &Transaction<'_>,
    batches: Vec<PublishBatch>,
    mode: MatchMode,
) -> Result<Applied> {
    let answers = batches
        .into_iter()
        .map(|batch| publish(tx, batch, mode))
        .collect::<Result<Vec<_>>>()?;
    Ok(Applied::Group(answers))
}

fn publish(tx: &Transaction<'_>, batch: PublishBatch, mode: MatchMode) -> Result<Answer> {
    let PublishBatch { time, entries } = batch;
    let mut responses = Vec::with_capacity(entries.len());
    let mut failures = 0;
    let mut delivery_ready = false;
    let mut buses = std::collections::BTreeMap::<String, Vec<_>>::new();
    let mut insert_event = tx.prepare_cached("INSERT INTO events VALUES(?1,?2,?3,?4)")?;
    for entry in entries {
        match entry {
            Err(error) => {
                failures += 1;
                responses.push(serde_json::to_value(error)?);
            }
            Ok(entry) => {
                insert_event.execute(params![entry.id, entry.bus, time, entry.event.get()])?;
                responses.push(json!({"EventId":entry.id}));
                buses
                    .entry(entry.bus)
                    .or_default()
                    .push((entry.id, entry.event));
            }
        }
    }
    for (bus, events) in buses {
        crate::archive::capture(tx, &bus, &events, time, false, mode)?;
        delivery_ready |= route(tx, &bus, events, time, &[], true, mode)?;
    }
    let mut answer = Answer::ok(json!({"Entries":responses,"FailedEntryCount":failures}));
    answer.delivery_ready = delivery_ready;
    Ok(answer)
}

pub fn route(
    tx: &Transaction<'_>,
    bus: &str,
    events: Vec<crate::archive::Event>,
    time: i64,
    filter: &[String],
    allow_forward: bool,
    mode: MatchMode,
) -> Result<bool> {
    let mut delivery_ready = false;
    let mut active_rules = tx.prepare_cached(
        "SELECT arn,name,pattern FROM rules WHERE bus=?1 AND enabled=1 ORDER BY name",
    )?;
    let mut targets = tx
        .prepare_cached("SELECT id,arn,target FROM targets WHERE bus=?1 AND rule=?2 ORDER BY id")?;
    let mut insert_delivery = tx.prepare_cached(
        "INSERT INTO deliveries(id,event_id,rule_arn,accepted,target,destination,available)
        VALUES(?1,?2,?3,?4,?5,?6,?4)",
    )?;

    let mut rules = active_rules
        .query_map([bus], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .peekable();
    if rules.peek().is_none() {
        return Ok(false);
    }
    let events = events
        .into_iter()
        .map(|(id, event)| {
            let mut event = decode_event(event.get())?;
            if mode.uses_aws_paths() {
                pattern::prepare(&mut event);
            }
            Ok((id, event))
        })
        .collect::<Result<Vec<_>>>()?;
    for rule in rules {
        let (rule_arn, rule_name, pattern) = rule?;
        if !filter.is_empty() && !filter.contains(&rule_arn) {
            continue;
        }
        let pattern: Value = serde_json::from_str(&pattern)?;
        let matches: Vec<_> = events
            .iter()
            .filter(|(_, event)| pattern::matches_prepared(&pattern, event, mode))
            .collect();
        if matches.is_empty() {
            continue;
        }
        let mut rows = targets.query(params![bus, rule_name])?;
        while let Some(row) = rows.next()? {
            let target_id: String = row.get(0)?;
            let destination: String = row.get(1)?;
            let target: String = row.get(2)?;
            if !allow_forward && destination.starts_with("arn:aws:events:") {
                continue;
            }
            for (id, _) in &matches {
                let delivery_id = auth::digest(format!("{id}\0{rule_arn}\0{target_id}").as_bytes());
                delivery_ready = true;
                insert_delivery.execute(params![
                    delivery_id,
                    id,
                    rule_arn,
                    time,
                    target,
                    destination
                ])?;
            }
        }
    }
    Ok(delivery_ready)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Work {
    pub id: String,
    pub event_id: String,
    pub accepted: i64,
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
    Forward { bus: String },
    ForwardAws { bus: String },
    ForwardAwsV2 { bus: String },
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
    available: i64,
}

const DELIVERY_COLUMNS: &str = "id,event_id,rule_arn,accepted,target,phase,attempts,phase_attempts,lease,dlq_deadline,error,target_error,retry_condition,available";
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

fn attempt_views() -> String {
    format!(
        "CREATE VIEW IF NOT EXISTS implicit_attempts(id,number,phase,started,finished,outcome,error) AS
        SELECT d.id,d.attempts,d.phase,d.available-{SEND_LEASE_MS},
               CASE WHEN d.lease=0 THEN max(d.finished,d.available-{SEND_LEASE_MS}) END,
               CASE WHEN d.lease=1 THEN 'in_flight' ELSE 'accepted' END,NULL
        FROM deliveries d WHERE ((d.lease=1 AND d.outcome IS NULL) OR d.outcome IN ('delivered','dead_lettered'))
        AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.id=d.id AND a.number=d.attempts);
        CREATE VIEW IF NOT EXISTS ledger_attempts AS
        SELECT id,number,phase,started,finished,outcome,error FROM attempts
        UNION ALL SELECT * FROM implicit_attempts;"
    )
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
        available: r.get(13)?,
    })
}

const PENDING_DESTINATIONS: &str = "WITH RECURSIVE destinations(arn) AS (
        SELECT min(destination) FROM deliveries WHERE outcome IS NULL
        UNION ALL SELECT (SELECT min(destination) FROM deliveries
            WHERE outcome IS NULL AND destination > arn) FROM destinations WHERE arn IS NOT NULL)";

pub async fn has_work(db: &Database, per_destination: usize) -> Result<bool> {
    db.run(move |db| {
        let sql = format!("{PENDING_DESTINATIONS}
            SELECT EXISTS(SELECT 1 FROM destinations WHERE
                EXISTS(SELECT 1 FROM deliveries WHERE destination=arn AND outcome IS NULL AND available<=?1)
                AND (SELECT count(*) FROM deliveries WHERE destination=arn
                    AND outcome IS NULL AND lease=1 AND available>?1) < ?2)");
        Ok(db.prepare_cached(&sql)?.query_row(params![now(),per_destination], |r| r.get(0))?)
    }).await
}

fn claim(
    tx: &Transaction<'_>,
    time: i64,
    limit: usize,
    per_destination: usize,
) -> Result<Vec<Work>> {
    // Seek to the first pending row of each ARN, skipping entire backlogs in the index.
    // A destination's first ready row always precedes its second in the fair ordering.
    let mut heads = tx.prepare_cached(
        &format!("{PENDING_DESTINATIONS} SELECT arn, ?2 - (SELECT count(*) FROM deliveries WHERE destination=arn
            AND outcome IS NULL AND lease=1 AND available>?1) AS slots
        FROM destinations JOIN deliveries AS head ON head.id=(
            SELECT id FROM deliveries WHERE destination=arn AND outcome IS NULL AND available<=?1
            ORDER BY available,id LIMIT 1)
        WHERE slots>0 ORDER BY head.available, head.id LIMIT ?3"),
    )?;
    let mut due = tx.prepare_cached(
        "SELECT available,id FROM deliveries
        WHERE destination=?1 AND outcome IS NULL AND available<=?2 ORDER BY available,id LIMIT ?3",
    )?;
    let mut candidates = Vec::new();
    let mut destinations = heads.query(params![time, per_destination, limit])?;
    while let Some(row) = destinations.next()? {
        let arn: String = row.get(0)?;
        let slots: usize = row.get(1)?;
        let mut rows = due.query(params![arn, time, limit.min(slots)])?;
        let mut rank = 0;
        while let Some(row) = rows.next()? {
            candidates.push((rank, row.get::<_, i64>(0)?, row.get::<_, String>(1)?));
            rank += 1;
        }
    }
    candidates.sort_unstable();
    let mut load = tx.prepare_cached(&format!(
        "SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE id=?1"
    ))?;
    let mut work = Vec::new();
    for (_, _, id) in candidates.into_iter().take(limit) {
        let mut run = load.query_row([id], read_delivery)?;
        if run.lease {
            let reason = "Previous attempt lost its lease; destination acceptance is unknown";
            record_attempt(
                tx,
                &run.id,
                run.attempts,
                run.phase,
                run.available,
                AttemptEnd {
                    time,
                    outcome: "unknown",
                    error: Some(reason),
                },
            )?;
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
        tx.prepare_cached("UPDATE deliveries SET available=?1,attempts=?2,phase_attempts=?3,lease=1,error=?4 WHERE id=?5")?.execute(
            params![time+SEND_LEASE_MS,attempt,phase_attempt,run.error,run.id])?;
        let deadline = run.deadline().min(time + SEND_LEASE_MS - 1000);
        let body: String = tx
            .prepare_cached("SELECT event FROM events WHERE id=?1")?
            .query_row([&run.event_id], |r| r.get(0))?;
        work.push(Work {
            id: run.id,
            event_id: run.event_id,
            accepted: run.accepted,
            rule_arn: run.rule_arn,
            event: decode_event(&body)?,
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

struct AttemptEnd<'a> {
    time: i64,
    outcome: &'a str,
    error: Option<&'a str>,
}

// The durable lease already records the open attempt. Append history once when it ends.
// Older stores and portable snapshots may have a physical in-flight row to finish.
fn record_attempt(
    tx: &Transaction<'_>,
    id: &str,
    number: u32,
    phase: u32,
    lease_until: i64,
    end: AttemptEnd<'_>,
) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO attempts(id,number,phase,started,finished,outcome,error)
        VALUES(?1,?2,?3,?4,max(?4,?5),?6,?7)
        ON CONFLICT(id,number) DO UPDATE SET finished=max(attempts.started,?5),
            outcome=excluded.outcome,error=excluded.error",
    )?
    .execute(params![
        id,
        number,
        phase,
        lease_until - SEND_LEASE_MS,
        end.time,
        end.outcome,
        end.error
    ])?;
    Ok(())
}

pub fn derived_id(scope: &str, id: &str) -> String {
    let hash = Sha256::digest(format!("{scope}\0{id}").as_bytes());
    let bytes: [u8; 16] = hash[..16].try_into().expect("SHA-256 is 32 bytes");
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

fn forward(
    tx: &Transaction<'_>,
    id: &str,
    attempt: u32,
    bus: &str,
    time: i64,
    mode: MatchMode,
) -> Result<Option<String>> {
    let source: Option<(String, String)> = tx
        .query_row(
            "SELECT e.event,e.bus FROM deliveries d JOIN events e ON e.id=d.event_id
         WHERE d.id=?1 AND d.attempts=?2 AND d.lease=1 AND d.phase=0 AND d.outcome IS NULL",
            params![id, attempt],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((body, source_bus)) = source else {
        return Ok(None);
    };
    if source_bus == bus || !catalog::has_bus(tx, bus)? {
        return Ok(None);
    }
    let new_id = derived_id("forward", id);
    let mut event = decode_event(&body)?;
    event["id"] = json!(new_id);
    let raw = serde_json::value::to_raw_value(&event)?;
    tx.execute(
        "INSERT INTO events VALUES(?1,?2,?3,?4)",
        params![new_id, bus, time, raw.get()],
    )?;
    let events = vec![(new_id.clone(), raw)];
    crate::archive::capture(tx, bus, &events, time, true, mode)?;
    route(tx, bus, events, time, &[], false, mode)?;
    Ok(Some(new_id))
}

fn complete(tx: &Transaction<'_>, mut report: CompletionReport) -> Result<()> {
    let forwarding = match &report.result {
        DeliveryResult::Forward { bus } => Some((bus, MatchMode::Legacy)),
        DeliveryResult::ForwardAws { bus } => Some((bus, MatchMode::Aws)),
        DeliveryResult::ForwardAwsV2 { bus } => Some((bus, MatchMode::AwsNumeric)),
        _ => None,
    };
    if let Some((bus, mode)) = forwarding {
        report.result = match forward(tx, &report.id, report.attempt, bus, report.time, mode)? {
            Some(message_id) => DeliveryResult::Accepted { message_id },
            None => DeliveryResult::Reject {
                error: "Local event bus no longer exists".into(),
            },
        };
    }
    if let DeliveryResult::Accepted { message_id } = &report.result {
        let updated = tx
            .prepare_cached(
                "UPDATE deliveries SET lease=0,
            outcome=CASE phase WHEN 0 THEN 'delivered' ELSE 'dead_lettered' END,
            finished=max(?1,accepted), error=CASE phase WHEN 0 THEN error ELSE target_error END,
            message_id=?2 WHERE id=?3 AND outcome IS NULL AND lease=1 AND attempts=?4 RETURNING phase,available,accepted",
            )?
            .query_row(params![report.time,message_id,report.id,report.attempt], |r| Ok((r.get(0)?,r.get(1)?,r.get::<_,i64>(2)?))).optional()?;
        if let Some((phase, available, accepted)) = updated {
            // A terminal success normally provides every field of its final attempt.
            // A backward clock step can clamp delivery.finished to a later value than
            // attempt.finished. Keep an explicit row when the two cannot be reconstructed.
            if report.time < accepted && available - SEND_LEASE_MS < accepted {
                record_attempt(
                    tx,
                    &report.id,
                    report.attempt,
                    phase,
                    available,
                    AttemptEnd {
                        time: report.time,
                        outcome: "accepted",
                        error: None,
                    },
                )?;
            } else {
                // A portable restore or an older binary may have opened a physical row.
                tx.prepare_cached(
                    "UPDATE attempts SET finished=max(started,?1),outcome='accepted',error=NULL
                    WHERE id=?2 AND number=?3 AND outcome='in_flight'",
                )?
                .execute(params![report.time, report.id, report.attempt])?;
            }
        }
        return Ok(());
    }
    let run = tx.prepare_cached(&format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE id=?1 AND outcome IS NULL AND lease=1 AND attempts=?2"))?.query_row(
        params![report.id,report.attempt], read_delivery).optional()?;
    let Some(run) = run else { return Ok(()) };
    let (outcome, error) = match &report.result {
        DeliveryResult::Accepted { .. }
        | DeliveryResult::Forward { .. }
        | DeliveryResult::ForwardAws { .. }
        | DeliveryResult::ForwardAwsV2 { .. } => unreachable!(),
        DeliveryResult::Retry { error, uncertain } => (
            if *uncertain { "unknown" } else { "retryable" },
            Some(error.as_str()),
        ),
        DeliveryResult::Reject { error } => ("rejected", Some(error.as_str())),
        DeliveryResult::Expired => ("expired", Some("Delivery deadline elapsed before send")),
    };
    record_attempt(
        tx,
        &run.id,
        report.attempt,
        run.phase,
        run.available,
        AttemptEnd {
            time: report.time,
            outcome,
            error,
        },
    )?;
    match &report.result {
        DeliveryResult::Accepted { .. }
        | DeliveryResult::Forward { .. }
        | DeliveryResult::ForwardAws { .. }
        | DeliveryResult::ForwardAwsV2 { .. } => unreachable!(),
        DeliveryResult::Retry { error, .. }
            if run.phase_attempts < run.max_attempts() && report.time < run.deadline() =>
        {
            let delay = (1000_i64 << run.phase_attempts.saturating_sub(1).min(8)).min(60_000);
            let jitter = i64::from_str_radix(&run.id[..4], 16).unwrap_or(0) % (delay / 4 + 1);
            let available = (report.time + delay + jitter).min(run.deadline());
            tx.prepare_cached("UPDATE deliveries SET available=?1,lease=0,error=?2 WHERE id=?3")?
                .execute(params![available, error, run.id])?;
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
        tx.prepare_cached("UPDATE deliveries SET phase=1,available=?1,phase_attempts=0,lease=0,dlq_deadline=?2,error=?3,target_error=?3,retry_condition=?4,destination=?6 WHERE id=?5")?.execute(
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
    tx.prepare_cached("UPDATE deliveries SET lease=0,outcome=?1,finished=max(?2,accepted),error=?3,message_id=?4 WHERE id=?5")?.execute(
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
    let mut attempts = db.prepare_cached("SELECT number,phase,started,finished,outcome,error FROM ledger_attempts WHERE id=?1 ORDER BY number")?;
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
    let event = decode_event(&raw)?;
    Ok(Answer::ok(
        json!({"bus":bus,"accepted_at_ms":accepted,"event":event}),
    ))
}

pub async fn metrics(db: &Database) -> Result<String> {
    db.run(|db| {
        let accepted: i64 = db.query_row("SELECT count(*) FROM events", [], |r| r.get(0))?;
        let mut stmt = db.prepare_cached(
            "SELECT coalesce(outcome,'pending'),count(*),min(available) FROM deliveries GROUP BY outcome",
        )?;
        let outcomes = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?,r.get::<_,i64>(2)?)))?;
        let mut oldest=None;
        let mut text = format!("weeny_eventbridge_accepted_events {accepted}\n");
        for row in outcomes {
            let (outcome, count, available) = row?;
            if outcome=="pending" {oldest=Some(available);}
            text.push_str(&format!(
                "weeny_eventbridge_deliveries{{outcome=\"{outcome}\"}} {count}\n"
            ));
        }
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
    fn stored_envelope_round_trips_each_supported_detail_depth() {
        // Ingress validates the Detail separately from the fields added by the bus.
        let mut detail = json!({});
        for _ in 0..128 {
            let raw = serde_json::to_string(&detail).unwrap();
            if let Ok(accepted) = serde_json::from_str::<Value>(&raw) {
                let event = json!({"source":"test","detail":accepted});
                assert_eq!(decode_event(&event.to_string()).unwrap(), event);
            }
            detail = json!({"child":detail});
        }
    }

    #[test]
    fn historical_publish_replays_with_the_original_matcher() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(crate::archive::SCHEMA)?;
        let tx = db.transaction()?;
        let pattern = json!({"detail": {"object": [{"exists": true}]}}).to_string();
        tx.execute(
            "INSERT INTO archives VALUES ('history','archive/history','b','bus/b',NULL,?1,0,0,0)",
            [&pattern],
        )?;
        let legacy = br#"{"Publish":{"time":11,"entries":[{"Ok":{"id":"old","bus":"b","event":{"id":"old","detail":{"object":{}}}}}]}}"#;
        apply(&tx, decode(legacy)?)?;
        let current = br#"{"PublishAws":{"time":12,"entries":[{"Ok":{"id":"new","bus":"b","event":{"id":"new","detail":{"object":{}}}}}]}}"#;
        apply(&tx, decode(current)?)?;
        let captured: String =
            tx.query_row("SELECT event_id FROM archive_events", [], |row| row.get(0))?;
        assert_eq!(captured, "old");
        Ok(())
    }

    #[test]
    fn numeric_publish_version_preserves_historical_delivery_and_archive_rows() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(crate::archive::SCHEMA)?;
        let tx = db.transaction()?;
        let pattern = json!({"detail":{"amount":[{"numeric":[">",1]}]}}).to_string();
        tx.execute(
            "INSERT INTO archives VALUES ('history','archive/history','b','bus/b',NULL,?1,0,0,0)",
            [&pattern],
        )?;
        tx.execute(
            "INSERT INTO rules VALUES ('b','test','rule','account',?1,NULL,1,'{}')",
            [&pattern],
        )?;
        tx.execute(
            "INSERT INTO targets VALUES ('b','test','target','queue','{}')",
            [],
        )?;
        let rounded = serde_json::from_str::<Value>("1.23456789012345678")?;
        let event = |id: &str, amount: Value| json!({"Ok":{"id":id,"bus":"b","event":{"detail":{"amount":amount}}}});
        for (command, ids) in [
            ("Publish", ["old-large", "old-rounded"]),
            ("PublishAws", ["aws-large", "aws-rounded"]),
            ("PublishAwsV2", ["new-large", "new-rounded"]),
        ] {
            let wire = json!({(command):{"time":11,"entries":[
                event(ids[0], json!(6_000_000_000u64)), event(ids[1], rounded.clone()),
            ]}});
            apply(&tx, decode(&serde_json::to_vec(&wire)?)?)?;
        }
        for table in ["archive_events", "deliveries"] {
            let mut statement =
                tx.prepare(&format!("SELECT event_id FROM {table} ORDER BY event_id"))?;
            let ids = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(ids, ["aws-rounded", "new-large", "old-rounded"]);
        }
        Ok(())
    }

    #[test]
    fn grouped_requests_keep_order_timestamps_errors_and_legacy_wire_shape() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(crate::archive::SCHEMA)?;
        let tx = db.transaction()?;
        let legacy = r#"{"Publish":{"time":11,"entries":[{"Ok":{"id":"e1","bus":"b","event":{"id":"e1","detail":{"v":1.0}}}},{"Err":{"ErrorCode":"Invalid","ErrorMessage":"bad"}}]}}"#;
        let Command::Publish(first) = decode::<Command>(legacy.as_bytes())? else {
            panic!("legacy publish")
        };
        let second = PublishBatch {
            time: 22,
            entries: vec![Ok(PublishEvent {
                bus: "b".into(),
                id: "e2".into(),
                event: serde_json::value::to_raw_value(&json!({"id":"e2"}))?,
            })],
        };
        let wire = encode(&Command::PublishGroup(vec![first, second]))?;
        let Applied::Group(parts) = apply(&tx, decode(&wire)?)? else {
            panic!("expected grouped publish results")
        };
        assert_eq!(parts.len(), 2);
        assert!(!parts[0].delivery_ready && !parts[1].delivery_ready);
        assert_eq!(
            parts[0].body["Entries"],
            json!([{"EventId":"e1"},{"ErrorCode":"Invalid","ErrorMessage":"bad"}])
        );
        assert_eq!(parts[1].body["Entries"], json!([{"EventId":"e2"}]));
        assert_eq!(parts[0].body["FailedEntryCount"], 1);
        assert_eq!(
            tx.query_row(
                "SELECT group_concat(accepted) FROM (SELECT accepted FROM events ORDER BY id)",
                [],
                |r| r.get::<_, String>(0)
            )?,
            "11,22"
        );
        Ok(())
    }

    #[test]
    fn active_lease_history_survives_backup_and_legacy_completion() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("ledger-attempt-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let db = Database::open(&dir.join("state.sqlite"))?;
        let id = {
            let mut conn = db.0.lock().unwrap();
            let tx = conn.transaction()?;
            let id = pending(&tx, "healthy", 100);
            claim(&tx, 110, 1, 1)?;
            assert_eq!(
                tx.query_row("SELECT count(*) FROM attempts", [], |r| r.get::<_, i64>(0))?,
                0
            );
            let page = history(&tx, None, 10, i64::MAX, "")?;
            let attempts = page.body["deliveries"][0]["attempts"].as_array().unwrap();
            assert_eq!(attempts.len(), 1);
            assert_eq!(attempts[0]["started_at_ms"], 110);
            assert_eq!(attempts[0]["outcome"], "in_flight");
            tx.commit()?;
            id
        };
        let backup = dir.join("backup.sqlite");
        db.backup(&backup)?;
        let restored = Database::open(&dir.join("restored.sqlite"))?;
        restored.restore(&backup)?;
        for store in [&db, &restored] {
            let mut conn = store.0.lock().unwrap();
            let tx = conn.transaction()?;
            assert_eq!(
                tx.query_row("SELECT count(*) FROM ledger_attempts", [], |r| r
                    .get::<_, i64>(0))?,
                1
            );
            complete(
                &tx,
                CompletionReport {
                    id: id.clone(),
                    attempt: 1,
                    time: 120,
                    result: DeliveryResult::Accepted {
                        message_id: "receipt".into(),
                    },
                },
            )?;
            let row: (i64, i64, String) = tx.query_row(
                "SELECT started,finished,outcome FROM ledger_attempts",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(row, (110, 120, "accepted".into()));
            tx.commit()?;
        }
        assert_eq!(
            Connection::open(&backup)?.query_row(
                "SELECT count(*) FROM attempts WHERE outcome='in_flight'",
                [],
                |r| r.get::<_, i64>(0)
            )?,
            1
        );
        drop((db, restored));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn terminal_success_is_portable_including_backward_clock_steps() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("ledger-terminal-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let db = Database::open(&dir.join("state.sqlite"))?;
        {
            let mut conn = db.0.lock().unwrap();
            let tx = conn.transaction()?;
            for (accepted, finished, explicit) in [(100, 120, 0), (200, 115, 1)] {
                let id = pending(&tx, "healthy", 100);
                claim(&tx, 110, 1, 1)?;
                // A retry can be ready before its original acceptance timestamp after a clock step.
                tx.execute(
                    "UPDATE deliveries SET accepted=?1 WHERE id=?2",
                    params![accepted, id],
                )?;
                complete(
                    &tx,
                    CompletionReport {
                        id: id.clone(),
                        attempt: 1,
                        time: finished,
                        result: DeliveryResult::Accepted {
                            message_id: "receipt".into(),
                        },
                    },
                )?;
                assert_eq!(
                    tx.query_row("SELECT count(*) FROM attempts WHERE id=?1", [&id], |r| r
                        .get::<_, i64>(0))?,
                    explicit
                );
                let times: (i64, i64) = tx.query_row(
                    "SELECT started,finished FROM ledger_attempts WHERE id=?1",
                    [&id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(times, (110, finished));
            }
            tx.commit()?;
        }
        let backup = dir.join("portable.sqlite");
        db.backup(&backup)?;
        assert_eq!(
            Connection::open(&backup)?.query_row(
                "SELECT count(*) FROM attempts WHERE outcome='accepted'",
                [],
                |r| r.get::<_, i64>(0)
            )?,
            2
        );
        drop(db);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn elapsed_age_and_a_saturated_destination_do_not_block_other_work() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch(&attempt_views()).unwrap();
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
    fn indexed_claim_matches_fair_order_with_ties_and_occupied_slots() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch(&attempt_views()).unwrap();
        let tx = db.transaction().unwrap();
        for n in 0..80 {
            pending(&tx, &format!("dest-{}", n % 7), 100 + n % 3);
        }
        claim(&tx, 101, 3, 1).unwrap();
        for limit in [1, 4, 12, 32] {
            let mut reference = tx.prepare("SELECT id FROM (
                SELECT id, available, row_number() OVER (PARTITION BY destination ORDER BY available,id) AS rank,
                3 - (SELECT count(*) FROM deliveries AS active WHERE active.destination=d.destination
                    AND active.outcome IS NULL AND active.lease=1 AND active.available>102) AS slots
                FROM deliveries d WHERE outcome IS NULL AND available<=102)
                WHERE rank<=slots ORDER BY rank,available,id LIMIT ?1").unwrap();
            let expected = reference
                .query_map([limit], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            let actual = claim(&tx, 102, limit, 3)
                .unwrap()
                .into_iter()
                .map(|job| job.id)
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn stale_or_repeated_success_cannot_acknowledge_another_attempt() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch(&attempt_views()).unwrap();
        let tx = db.transaction().unwrap();
        let id = pending(&tx, "healthy", 10);
        let first = claim(&tx, 10, 1, 1).unwrap().pop().unwrap();
        let second = claim(&tx, 10 + SEND_LEASE_MS, 1, 1).unwrap().pop().unwrap();
        for (attempt, message_id) in [
            (first.attempt, "stale"),
            (second.attempt, "accepted"),
            (second.attempt, "repeat"),
        ] {
            complete(
                &tx,
                CompletionReport {
                    id: id.clone(),
                    attempt,
                    time: 11 + SEND_LEASE_MS,
                    result: DeliveryResult::Accepted {
                        message_id: message_id.into(),
                    },
                },
            )
            .unwrap();
        }
        let row: (String, String, String) = tx.query_row("SELECT d.message_id, a.outcome, b.outcome FROM deliveries d
            JOIN ledger_attempts a ON a.id=d.id AND a.number=1 JOIN ledger_attempts b ON b.id=d.id AND b.number=2 WHERE d.id=?1",
            [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(
            row,
            ("accepted".into(), "unknown".into(), "accepted".into())
        );
    }

    #[test]
    fn exhausted_retry_moves_to_dlq_with_the_original_delivery_id() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch(&attempt_views()).unwrap();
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

#[cfg(test)]
#[path = "../bench/ledger_pages.rs"]
mod ledger_pages;
