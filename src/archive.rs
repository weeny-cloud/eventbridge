use crate::{
    catalog::{self, Page},
    cluster::Engine,
    model::{Config, event_time, name_valid, now},
    pattern::{self, MatchMode},
    store::{self, Answer, Command},
};
use anyhow::Result;
use chrono::DateTime;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use std::time::Duration;

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS archives (
    name TEXT PRIMARY KEY, arn TEXT NOT NULL, bus TEXT NOT NULL, source TEXT NOT NULL,
    description TEXT, pattern TEXT, days INTEGER NOT NULL, created INTEGER NOT NULL,
    seq INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS archives_by_bus ON archives(bus,name);
CREATE TABLE IF NOT EXISTS archive_events (
    archive TEXT NOT NULL, seq INTEGER NOT NULL, event_id TEXT NOT NULL, occurred INTEGER NOT NULL,
    captured INTEGER NOT NULL, forwarded INTEGER NOT NULL, PRIMARY KEY(archive,seq)
);
CREATE INDEX IF NOT EXISTS archive_events_in_order ON archive_events(archive,occurred,seq);
CREATE INDEX IF NOT EXISTS archive_events_by_age ON archive_events(archive,captured,seq);
CREATE TABLE IF NOT EXISTS replays (
    name TEXT PRIMARY KEY, archive TEXT NOT NULL, state TEXT NOT NULL, started INTEGER NOT NULL,
    ended INTEGER, last_time INTEGER, last_seq INTEGER NOT NULL DEFAULT 0, request TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS replays_by_state ON replays(state,started,name);
";

pub const TABLES: &[(&str, &str)] = &[
    (
        "archives",
        "name,arn,bus,source,description,pattern,days,created,seq",
    ),
    (
        "archive_events",
        "archive,seq,event_id,occurred,captured,forwarded",
    ),
    (
        "replays",
        "name,archive,state,started,ended,last_time,last_seq,request",
    ),
];

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveInput {
    pub archive_name: String,
    pub event_source_arn: Option<String>,
    pub description: Option<String>,
    pub event_pattern: Option<String>,
    pub retention_days: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveKey {
    pub archive_name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ReplayKey {
    pub replay_name: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Destination {
    pub arn: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_arns: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ReplayInput {
    pub replay_name: String,
    pub event_source_arn: String,
    pub destination: Destination,
    pub description: Option<String>,
    pub event_start_time: f64,
    pub event_end_time: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ListInput {
    pub name_prefix: Option<String>,
    pub event_source_arn: Option<String>,
    pub state: Option<String>,
    pub limit: Option<usize>,
    pub next_token: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub enum Mutation {
    Create(ArchiveDefinition),
    Update {
        name: String,
        description: Option<String>,
        pattern: Option<String>,
        days: Option<u32>,
        time: i64,
    },
    Delete(String),
    Start {
        name: String,
        archive: String,
        replay: Replay,
        time: i64,
    },
    Cancel {
        name: String,
        time: i64,
    },
    Tick(i64),
}

#[derive(Serialize, Deserialize)]
pub struct ArchiveDefinition {
    name: String,
    arn: String,
    bus: String,
    source: String,
    description: Option<String>,
    pattern: Option<String>,
    days: u32,
    created: i64,
}

#[derive(Serialize, Deserialize)]
pub struct Replay {
    arn: String,
    source: String,
    bus: String,
    destination: Destination,
    description: Option<String>,
    from: i64,
    through: i64,
    cutoff: i64,
    keep_after: i64,
}

pub enum Read {
    Archive(String),
    Replay(String),
    Archives {
        prefix: String,
        source: String,
        state: String,
        page: Page,
    },
    Replays {
        prefix: String,
        source: String,
        state: String,
        page: Page,
    },
}

fn arn(config: &Config, resource: &str, name: &str) -> String {
    format!(
        "arn:aws:events:{}:{}:{resource}/{name}",
        config.region, config.account_id
    )
}

pub fn create(config: &Config, input: ArchiveInput, time: i64) -> Result<Mutation, Answer> {
    let source = input
        .event_source_arn
        .ok_or_else(|| Answer::invalid("EventSourceArn is required"))?;
    let bus = config
        .target_bus(&source)
        .ok_or_else(|| Answer::invalid("Expected a local event bus ARN"))?;
    Ok(Mutation::Create(ArchiveDefinition {
        arn: arn(config, "archive", &input.archive_name),
        name: input.archive_name,
        bus,
        source,
        description: input.description,
        pattern: input.event_pattern,
        days: input.retention_days.unwrap_or(0),
        created: time,
    }))
}

pub fn start(config: &Config, input: ReplayInput, time: i64) -> Result<Mutation, Answer> {
    let archive = input
        .event_source_arn
        .strip_prefix(&arn(config, "archive", ""))
        .filter(|name| name_valid(name, 48))
        .ok_or_else(|| Answer::invalid("Expected a local archive ARN"))?
        .to_owned();
    let bus = config
        .target_bus(&input.destination.arn)
        .ok_or_else(|| Answer::invalid("Expected a local event bus ARN"))?;
    let rule_prefix = config.rule_arn(&bus, "");
    if input.destination.filter_arns.len() > 100
        || !input.destination.filter_arns.iter().all(|arn| {
            arn.strip_prefix(&rule_prefix)
                .is_some_and(|name| name_valid(name, 64))
        })
    {
        return Err(Answer::invalid(
            "FilterArns must identify rules on the replay bus",
        ));
    }
    let from = (input.event_start_time * 1000.0).round() as i64;
    let through = (input.event_end_time * 1000.0).round() as i64;
    if from > through || event_time(from).is_none() || event_time(through).is_none() {
        return Err(Answer::invalid("Invalid replay event time range"));
    }
    Ok(Mutation::Start {
        replay: Replay {
            arn: arn(config, "replay", &input.replay_name),
            source: input.event_source_arn,
            bus,
            destination: input.destination,
            description: input.description,
            from,
            through,
            cutoff: 0,
            keep_after: 0,
        },
        name: input.replay_name,
        archive,
        time,
    })
}

fn seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

fn keep_after(days: u32, time: i64) -> i64 {
    if days == 0 {
        i64::MIN
    } else {
        time.saturating_sub(i64::from(days) * 86_400_000)
    }
}

fn busy(db: &Connection, archive: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM replays WHERE archive=?1 AND state IN ('STARTING','RUNNING','CANCELLING'))",
        [archive],
        |row| row.get(0),
    )?)
}

fn conflict(message: &str) -> Answer {
    Answer::error(400, "IllegalStatusException", message)
}

pub fn write(tx: &Transaction<'_>, operation: Mutation, mode: MatchMode) -> Result<Answer> {
    let aws_parity = mode.uses_aws_paths();
    match operation {
        Mutation::Create(a) => {
            if !catalog::has_bus(tx, &a.bus)? {
                return Ok(Answer::missing());
            }
            if tx.execute(
                "INSERT OR IGNORE INTO archives VALUES (?1,?2,?3,?4,?5,?6,?7,?8,0)",
                params![
                    a.name,
                    a.arn,
                    a.bus,
                    a.source,
                    a.description,
                    a.pattern,
                    a.days,
                    a.created
                ],
            )? == 0
            {
                return Ok(Answer::error(
                    400,
                    "ResourceAlreadyExistsException",
                    "Archive already exists",
                ));
            }
            archive_reply(tx, &a.name)
        }
        Mutation::Update {
            name,
            description,
            pattern,
            days,
            time,
        } => {
            // Apply a changed retention policy after removing previously expired rows.
            if let Some(days) = days {
                if busy(tx, &name)? {
                    return Ok(conflict("Cannot change retention during an active replay"));
                }
                prune(tx, &name, time)?;
                tx.execute(
                    "UPDATE archives SET days=?2 WHERE name=?1",
                    params![name, days],
                )?;
            }
            tx.execute("UPDATE archives SET description=coalesce(?2,description),pattern=coalesce(?3,pattern) WHERE name=?1",
                params![name,description,pattern])?;
            archive_reply(tx, &name)
        }
        Mutation::Delete(name) => {
            if busy(tx, &name)? {
                return Ok(conflict(
                    "Cancel the active replay before deleting the archive",
                ));
            }
            if tx.execute("DELETE FROM archives WHERE name=?1", [&name])? == 0 {
                return Ok(Answer::missing());
            }
            tx.execute("DELETE FROM archive_events WHERE archive=?1", [&name])?;
            Ok(Answer::ok(json!({})))
        }
        Mutation::Start {
            name,
            archive,
            mut replay,
            time,
        } => {
            let source = tx
                .query_row(
                    "SELECT bus,days,seq FROM archives WHERE name=?1",
                    [&archive],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, u32>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((bus, days, seq)) = source else {
                return Ok(Answer::missing());
            };
            if bus != replay.bus {
                return Ok(Answer::invalid("Replay must return to the source bus"));
            }
            let count: u32 = tx.query_row(
                "SELECT count(*) FROM replays WHERE state IN ('STARTING','RUNNING','CANCELLING')",
                [],
                |r| r.get(0),
            )?;
            if count >= 10 {
                return Ok(Answer::error(
                    400,
                    "LimitExceededException",
                    "A maximum of ten replays may run concurrently",
                ));
            }
            replay.cutoff = seq;
            replay.keep_after = keep_after(days, time);
            let state = if aws_parity { "STARTING" } else { "RUNNING" };
            if tx.execute("INSERT OR IGNORE INTO replays(name,archive,state,started,request) VALUES (?1,?2,?3,?4,?5)",
                params![name,archive,state,time,serde_json::to_string(&replay)?])? == 0 {
                return Ok(Answer::error(400,"ResourceAlreadyExistsException","Replay already exists"));
            }
            Ok(Answer::ok(
                json!({"ReplayArn":replay.arn,"State":state,"ReplayStartTime":seconds(time)}),
            ))
        }
        Mutation::Cancel { name, time } => {
            let found = replay_doc(tx, &name)?;
            let Some(doc) = found else {
                return Ok(Answer::missing());
            };
            if !aws_parity {
                if tx.execute(
                    "UPDATE replays SET state='CANCELLED',ended=?2 WHERE name=?1 AND state='RUNNING'",
                    params![name,time],
                )? == 0 && doc["State"] != "CANCELLED" {
                    return Ok(conflict("Replay has already completed"));
                }
                return Ok(Answer::ok(
                    json!({"ReplayArn":doc["ReplayArn"],"State":"CANCELLED"}),
                ));
            }
            if tx.execute(
                "UPDATE replays SET state='CANCELLING' WHERE name=?1 AND state IN ('STARTING','RUNNING')",
                [&name],
            )? == 0
            {
                return Ok(conflict(&format!("Replay {name} is not in a valid state for this operation.")));
            }
            Ok(Answer::ok(
                json!({"ReplayArn":doc["ReplayArn"],"State":"CANCELLING"}),
            ))
        }
        Mutation::Tick(time) => tick(tx, time, mode),
    }
}

pub type Event = (String, Box<RawValue>);

pub fn capture(
    tx: &Transaction<'_>,
    bus: &str,
    events: &[Event],
    time: i64,
    forwarded: bool,
    mode: MatchMode,
) -> Result<()> {
    let mut stmt =
        tx.prepare_cached("SELECT name,pattern FROM archives WHERE bus=?1 ORDER BY name")?;
    let archives = stmt
        .query_map([bus], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .map(|row| -> Result<_> {
            let (name, filter) = row?;
            Ok((
                name,
                filter
                    .map(|value| serde_json::from_str::<Value>(&value))
                    .transpose()?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    if archives.is_empty() {
        return Ok(());
    }
    let mut sequence =
        tx.prepare_cached("UPDATE archives SET seq=seq+1 WHERE name=?1 RETURNING seq")?;
    let mut insert = tx.prepare_cached("INSERT INTO archive_events VALUES(?1,?2,?3,?4,?5,?6)")?;
    for (id, raw) in events {
        let mut event = store::decode_event(raw.get())?;
        if event.get("replay-name").is_some() {
            continue;
        }
        let occurred = event["time"]
            .as_str()
            .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
            .map_or(time, |value| value.timestamp_millis());
        if mode.uses_aws_paths() && archives.iter().any(|(_, filter)| filter.is_some()) {
            pattern::prepare(&mut event);
        }
        for (name, filter) in &archives {
            if filter
                .as_ref()
                .is_some_and(|filter| !pattern::matches_prepared(filter, &event, mode))
            {
                continue;
            }
            let seq: i64 = sequence.query_row([name], |row| row.get(0))?;
            insert.execute(params![name, seq, id, occurred, time, forwarded])?;
        }
    }
    Ok(())
}

fn archive_reply(tx: &Connection, name: &str) -> Result<Answer> {
    Ok(tx.query_row("SELECT arn,created FROM archives WHERE name=?1",[name],
        |r| Ok(json!({"ArchiveArn":r.get::<_,String>(0)?,"State":"ENABLED","CreationTime":seconds(r.get(1)?)})))
        .optional()?.map_or_else(Answer::missing,Answer::ok))
}

fn archive_doc(db: &Connection, name: &str, time: i64) -> Result<Option<Value>> {
    let row = db
        .query_row(
            "SELECT arn,source,description,pattern,days,created FROM archives WHERE name=?1",
            [name],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, u32>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((arn, source, description, pattern, days, created)) = row else {
        return Ok(None);
    };
    let (count,size): (u64,u64) = db.query_row("SELECT count(*),coalesce(sum(length(CAST(e.event AS BLOB))),0)
        FROM archive_events a JOIN events e ON e.id=a.event_id WHERE a.archive=?1 AND a.captured>=?2",
        params![name,keep_after(days,time)],|r| Ok((r.get(0)?,r.get(1)?)))?;
    let mut doc = json!({"ArchiveArn":arn,"ArchiveName":name,"EventSourceArn":source,
        "State":"ENABLED","RetentionDays":days,"CreationTime":seconds(created),"EventCount":count,"SizeBytes":size});
    optional(&mut doc, "Description", description);
    optional(&mut doc, "EventPattern", pattern);
    Ok(Some(doc))
}

fn optional(doc: &mut Value, key: &str, value: Option<impl Serialize>) {
    if let Some(value) = value {
        doc[key] = json!(value);
    }
}

fn replay_doc(db: &Connection, name: &str) -> Result<Option<Value>> {
    let row = db
        .query_row(
            "SELECT state,started,ended,last_time,request FROM replays WHERE name=?1",
            [name],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((state, started, ended, last, request)) = row else {
        return Ok(None);
    };
    let replay: Replay = serde_json::from_str(&request)?;
    let mut doc = json!({"ReplayName":name,"ReplayArn":replay.arn,"EventSourceArn":replay.source,
        "Destination":replay.destination,"State":state,"ReplayStartTime":seconds(started),
        "EventStartTime":seconds(replay.from),"EventEndTime":seconds(replay.through)});
    optional(&mut doc, "Description", replay.description);
    optional(&mut doc, "ReplayEndTime", ended.map(seconds));
    optional(&mut doc, "EventLastReplayedTime", last.map(seconds));
    Ok(Some(doc))
}

pub fn read(db: &Connection, operation: Read) -> Result<Answer> {
    match operation {
        Read::Archive(name) => {
            Ok(archive_doc(db, &name, now())?.map_or_else(Answer::missing, Answer::ok))
        }
        Read::Replay(name) => Ok(replay_doc(db, &name)?.map_or_else(Answer::missing, Answer::ok)),
        Read::Archives {
            prefix,
            source,
            state,
            page,
        } => {
            let mut stmt = db.prepare(
                "SELECT name FROM archives WHERE name>?1 AND substr(name,1,length(?2))=?2
                AND (?3='' OR source=?3) AND (?4='' OR ?4='ENABLED') ORDER BY name LIMIT ?5",
            )?;
            let mut names = stmt.query(params![page.after, prefix, source, state, page.fetch()])?;
            let mut docs = Vec::new();
            let time = now();
            while let Some(row) = names.next()? {
                let name: String = row.get(0)?;
                if let Some(doc) = archive_doc(db, &name, time)? {
                    docs.push((name, doc));
                }
            }
            Ok(page.answer("Archives", docs))
        }
        Read::Replays {
            prefix,
            source,
            state,
            page,
        } => {
            let mut stmt = db.prepare("SELECT name FROM replays WHERE name>?1 AND substr(name,1,length(?2))=?2
                AND (?3='' OR json_extract(request,'$.source')=?3) AND (?4='' OR state=?4) ORDER BY name LIMIT ?5")?;
            let mut names = stmt.query(params![page.after, prefix, source, state, page.fetch()])?;
            let mut docs = Vec::new();
            while let Some(row) = names.next()? {
                let name: String = row.get(0)?;
                if let Some(doc) = replay_doc(db, &name)? {
                    docs.push((name, doc));
                }
            }
            Ok(page.answer("Replays", docs))
        }
    }
}

const EXPIRED_ARCHIVE: &str = "SELECT a.name FROM archives a WHERE a.days>0
    AND NOT EXISTS (SELECT 1 FROM replays r WHERE r.archive=a.name AND r.state IN ('STARTING','RUNNING','CANCELLING'))
    AND EXISTS (SELECT 1 FROM archive_events e WHERE e.archive=a.name AND e.captured<?1-a.days*86400000)
    ORDER BY a.name LIMIT 1";

fn prune(tx: &Transaction<'_>, name: &str, time: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM archive_events WHERE archive=?1
        AND captured<?2-(SELECT days*86400000 FROM archives WHERE name=?1 AND days>0)",
        params![name, time],
    )?;
    Ok(())
}

fn tick(tx: &Transaction<'_>, time: i64, mode: MatchMode) -> Result<Answer> {
    if mode.uses_aws_paths() {
        tx.execute(
            "UPDATE replays SET state='CANCELLED',ended=?1 WHERE state='CANCELLING'",
            [time],
        )?;
        tx.execute(
            "UPDATE replays SET state='RUNNING' WHERE state='STARTING'",
            [],
        )?;
    }
    let (mut ready, mut moved) = (false, false);
    let mut jobs = tx.prepare("SELECT name,archive,last_time,last_seq,request FROM replays WHERE state='RUNNING' ORDER BY started,name")?;
    let mut jobs = jobs.query([])?;
    while let Some(job) = jobs.next()? {
        let name: String = job.get(0)?;
        let archive: String = job.get(1)?;
        let last_time: Option<i64> = job.get(2)?;
        let last_seq: i64 = job.get(3)?;
        let replay: Replay = serde_json::from_str(&job.get::<_, String>(4)?)?;
        let next = tx
            .query_row(
                "SELECT a.occurred,a.seq,a.event_id,a.forwarded,e.event
            FROM archive_events a JOIN events e ON e.id=a.event_id WHERE a.archive=?1 AND a.seq<=?2
                AND a.occurred BETWEEN ?3 AND ?4 AND a.captured>=?5 AND (a.occurred,a.seq)>(?6,?7)
            ORDER BY a.occurred,a.seq LIMIT 1",
                params![
                    archive,
                    replay.cutoff,
                    replay.from,
                    replay.through,
                    replay.keep_after,
                    last_time.unwrap_or(i64::MIN),
                    last_seq
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, bool>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        if let Some((occurred, seq, original, forwarded, body)) = next {
            let id = store::derived_id(&replay.arn, &original);
            let mut event = store::decode_event(&body)?;
            event["id"] = json!(id);
            event["replay-name"] = json!(name);
            let raw = serde_json::value::to_raw_value(&event)?;
            tx.execute(
                "INSERT INTO events VALUES(?1,?2,?3,?4)",
                params![id, replay.bus, time, raw.get()],
            )?;
            ready |= store::route(
                tx,
                &replay.bus,
                vec![(id, raw)],
                time,
                &replay.destination.filter_arns,
                !forwarded,
                mode,
            )?;
            tx.execute(
                "UPDATE replays SET last_time=?2,last_seq=?3 WHERE name=?1",
                params![name, occurred, seq],
            )?;
            moved = true;
        } else {
            tx.execute(
                "UPDATE replays SET state='COMPLETED',ended=?2 WHERE name=?1",
                params![name, time],
            )?;
        }
    }
    if !moved
        && let Some(name) = tx
            .query_row(EXPIRED_ARCHIVE, [time], |r| r.get::<_, String>(0))
            .optional()?
    {
        tx.execute("DELETE FROM archive_events WHERE archive=?1 AND seq IN (SELECT seq FROM archive_events e
            WHERE e.archive=?1 AND e.captured<?2-(SELECT days*86400000 FROM archives WHERE name=?1)
            ORDER BY captured,seq LIMIT 1000)",params![name,time])?;
    }
    let mut answer = Answer::ok(json!({}));
    answer.delivery_ready = ready;
    Ok(answer)
}

pub async fn run(engine: Engine) {
    let mut timer = tokio::time::interval(Duration::from_millis(100));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_maintenance = 0;
    loop {
        timer.tick().await;
        if !engine.may_dispatch() {
            continue;
        }
        let time = now();
        let maintenance = time.saturating_sub(last_maintenance) >= 60_000;
        let pending = engine
            .db
            .run(move |db| -> Result<bool> {
                let running = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM replays WHERE state IN ('STARTING','RUNNING','CANCELLING'))",
                    [],
                    |row| row.get(0),
                )?;
                Ok(running
                    || (maintenance
                        && db
                            .query_row(EXPIRED_ARCHIVE, [time], |_| Ok(()))
                            .optional()?
                            .is_some()))
            })
            .await
            .unwrap_or(false);
        if maintenance {
            last_maintenance = time;
        }
        if pending {
            engine
                .write(Command::ArchiveAwsV2(Mutation::Tick(time)))
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_replay_cancellation_allows_immediate_archive_delete() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(store::SCHEMA)?;
        let tx = db.transaction()?;
        tx.execute("INSERT INTO archives VALUES ('history','archive/history','source','bus/source',NULL,NULL,0,0,0)",[])?;
        let commands = [
            json!({"Archive":{"Start":{
                "name":"run","time":100,"archive":"history",
                "replay":{"arn":"replay/run","source":"archive/history","bus":"source","destination":{"Arn":"bus/source","FilterArns":[]},
                    "description":null,"from":0,"through":100,"cutoff":0,"keep_after":0}
            }}}),
            json!({"Archive":{"Cancel":{"name":"run","time":101}}}),
            json!({"Archive":{"Delete":"history"}}),
        ];
        let deserialize =
            |value: Value| -> Result<Command> { store::decode(&serde_json::to_vec(&value)?) };
        let [start, cancel, delete] = commands;
        assert_eq!(
            store::apply(&tx, deserialize(start)?)?.into_answer().body["State"],
            "RUNNING"
        );
        assert_eq!(
            store::apply(&tx, deserialize(cancel)?)?.into_answer().body["State"],
            "CANCELLED"
        );
        assert_eq!(
            store::apply(&tx, deserialize(delete)?)?
                .into_answer()
                .status,
            200
        );
        assert!(archive_doc(&tx, "history", 102)?.is_none());
        Ok(())
    }

    #[test]
    fn replay_cursor_is_durable_and_expired_entries_stay_expired() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(store::SCHEMA)?;
        let tx = db.transaction()?;
        let time = 280_000_000_i64;
        tx.execute("INSERT INTO archives VALUES ('history','archive/history','source','bus/source',NULL,NULL,1,0,4)",[])?;
        for (seq, captured, occurred) in [(1, 0, 10), (2, time, 30), (3, time, 20), (4, time, 30)] {
            let id = seq.to_string();
            tx.execute(
                "INSERT INTO events VALUES (?1,'source',?2,?3)",
                params![id, captured, json!({"id":id}).to_string()],
            )?;
            tx.execute(
                "INSERT INTO archive_events VALUES ('history',?1,?2,?3,?4,0)",
                params![seq, id, occurred, captured],
            )?;
        }
        let replay = Replay {
            arn: "replay/run".into(),
            source: "archive/history".into(),
            bus: "source".into(),
            destination: Destination {
                arn: "bus/source".into(),
                filter_arns: vec![],
            },
            description: None,
            from: 0,
            through: 100,
            cutoff: 4,
            keep_after: keep_after(1, time),
        };
        tx.execute("INSERT INTO replays(name,archive,state,started,request) VALUES ('run','history','RUNNING',?1,?2)",
            params![time,serde_json::to_string(&replay)?])?;
        // A later insertion with an earlier event time is outside this replay's input set.
        tx.execute("INSERT INTO events VALUES ('5','source',?1,'{}')", [time])?;
        tx.execute(
            "INSERT INTO archive_events VALUES ('history',5,'5',15,?1,0)",
            [time],
        )?;
        tick(&tx, time, MatchMode::AwsNumeric)?;
        assert_eq!(
            replay_doc(&tx, "run")?.unwrap()["EventLastReplayedTime"],
            0.020
        );
        let status = write(
            &tx,
            Mutation::Cancel {
                name: "run".into(),
                time,
            },
            MatchMode::AwsNumeric,
        )?;
        assert_eq!(status.body["State"], "CANCELLING");
        tick(&tx, time + 1, MatchMode::AwsNumeric)?;
        let replay_count: i64 = tx.query_row(
            "SELECT count(*) FROM events WHERE json_extract(event,'$.replay-name')='run'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(replay_count, 1);
        let response = write(
            &tx,
            Mutation::Update {
                name: "history".into(),
                description: None,
                pattern: None,
                days: Some(0),
                time,
            },
            MatchMode::AwsNumeric,
        )?;
        assert_eq!(response.status, 200);
        assert_eq!(archive_doc(&tx, "history", time)?.unwrap()["EventCount"], 4);
        tx.commit()?;
        Ok(())
    }
}
