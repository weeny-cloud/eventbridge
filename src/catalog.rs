use crate::model::{Tag, Target, tags_valid};
use crate::store::{Answer, EntryError};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[derive(Deserialize, Serialize)]
pub enum Mutation {
    CreateBus {
        name: String,
        arn: String,
        description: Option<String>,
        time: i64,
        tags: Vec<Tag>,
    },
    UpdateBus {
        name: String,
        description: Option<String>,
        time: i64,
    },
    DeleteBus {
        name: String,
    },
    PutRule {
        bus: String,
        name: String,
        arn: String,
        account: String,
        pattern: String,
        description: Option<String>,
        enabled: bool,
        tags: Vec<Tag>,
    },
    RuleState {
        bus: String,
        name: String,
        enabled: bool,
    },
    DeleteRule {
        bus: String,
        name: String,
    },
    PutTargets {
        bus: String,
        rule: String,
        entries: Vec<TargetEntry>,
    },
    RemoveTargets {
        bus: String,
        rule: String,
        ids: Vec<String>,
    },
    Tags {
        arn: String,
        put: Vec<Tag>,
        remove: Vec<String>,
    },
}

#[derive(Deserialize, Serialize)]
pub struct TargetEntry {
    pub id: String,
    pub target: Result<Target, EntryError>,
}

pub enum Read {
    DescribeBus {
        name: String,
    },
    ListBuses {
        prefix: String,
        page: Page,
    },
    DescribeRule {
        bus: String,
        name: String,
    },
    ListRules {
        bus: String,
        prefix: String,
        page: Page,
    },
    ListRuleNamesByTarget {
        bus: String,
        arn: String,
        page: Page,
    },
    ListTargets {
        bus: String,
        rule: String,
        page: Page,
    },
    ListTags {
        arn: String,
    },
}

pub struct Page {
    pub limit: usize,
    pub after: String,
    pub scope: String,
}

impl Page {
    pub fn answer(self, key: &str, rows: Vec<(String, Value)>) -> Answer {
        let mut answer = json!({key:rows.iter().take(self.limit).map(|(_, item)| item.clone()).collect::<Vec<_>>()});
        if rows.len() > self.limit {
            answer["NextToken"] = json!(format!("{}.{}", self.scope, rows[self.limit - 1].0));
        }
        Answer::ok(answer)
    }

    pub fn fetch(&self) -> usize {
        self.limit + 1
    }
}

pub fn has_bus(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM buses WHERE name=?1)",
        [name],
        |r| r.get(0),
    )?)
}

fn has_rule(db: &Connection, bus: &str, name: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM rules WHERE bus=?1 AND name=?2)",
        params![bus, name],
        |r| r.get(0),
    )?)
}

fn empty() -> Answer {
    Answer::ok(Value::Null)
}

pub fn write(tx: &Transaction<'_>, mutation: Mutation) -> Result<Answer> {
    match mutation {
        Mutation::CreateBus {
            name,
            arn,
            description,
            time,
            tags,
        } => {
            let changed = tx.execute(
                "INSERT OR IGNORE INTO buses VALUES(?1,?2,?3,?4,?4,?5)",
                params![name, arn, description, time, serde_json::to_string(&tags)?],
            )?;
            if changed == 0 {
                return Ok(Answer::error(
                    400,
                    "ResourceAlreadyExistsException",
                    "Event bus already exists",
                ));
            }
            let mut answer = json!({"EventBusArn":arn});
            insert_optional(&mut answer, "Description", description);
            Ok(Answer::ok(answer))
        }
        Mutation::UpdateBus {
            name,
            description,
            time,
        } => {
            let changed = tx.execute(
                "UPDATE buses SET description=coalesce(?2,description),modified=?3 WHERE name=?1",
                params![name, description, time],
            )?;
            if changed == 0 {
                return Ok(Answer::missing());
            }
            let (arn, description): (String, Option<String>) = tx.query_row(
                "SELECT arn,description FROM buses WHERE name=?1",
                [&name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let mut answer = json!({"Name":name,"Arn":arn});
            insert_optional(&mut answer, "Description", description);
            Ok(Answer::ok(answer))
        }
        Mutation::DeleteBus { name } => {
            let rules: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM rules WHERE bus=?1)",
                [&name],
                |r| r.get(0),
            )?;
            if rules {
                return Ok(Answer::invalid("Remove all rules before deleting a bus"));
            }
            let archived: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM archives WHERE bus=?1)",
                [&name],
                |r| r.get(0),
            )?;
            if archived {
                return Ok(Answer::invalid("Remove all archives before deleting a bus"));
            }
            tx.execute("DELETE FROM buses WHERE name=?1", [&name])?;
            Ok(empty())
        }
        Mutation::PutRule {
            bus,
            name,
            arn,
            account,
            pattern,
            description,
            enabled,
            tags,
        } => {
            if !has_bus(tx, &bus)? {
                return Ok(Answer::missing());
            }
            tx.execute("INSERT INTO rules VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                ON CONFLICT(bus,name) DO UPDATE SET pattern=excluded.pattern,description=excluded.description,enabled=excluded.enabled",
                params![bus,name,arn,account,pattern,description,enabled,serde_json::to_string(&tags)?])?;
            Ok(Answer::ok(json!({"RuleArn":arn})))
        }
        Mutation::RuleState { bus, name, enabled } => {
            let changed = tx.execute(
                "UPDATE rules SET enabled=?3 WHERE bus=?1 AND name=?2",
                params![bus, name, enabled],
            )?;
            Ok(if changed == 0 {
                Answer::missing()
            } else {
                empty()
            })
        }
        Mutation::DeleteRule { bus, name } => {
            if !has_bus(tx, &bus)? {
                return Ok(Answer::missing());
            }
            let targets: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM targets WHERE bus=?1 AND rule=?2)",
                params![bus, name],
                |r| r.get(0),
            )?;
            if targets {
                return Ok(Answer::invalid("Remove all targets before deleting a rule"));
            }
            tx.execute(
                "DELETE FROM rules WHERE bus=?1 AND name=?2",
                params![bus, name],
            )?;
            Ok(empty())
        }
        Mutation::PutTargets { bus, rule, entries } => put_targets(tx, &bus, &rule, entries),
        Mutation::RemoveTargets { bus, rule, ids } => {
            if !has_rule(tx, &bus, &rule)? {
                return Ok(Answer::missing());
            }
            let mut delete =
                tx.prepare_cached("DELETE FROM targets WHERE bus=?1 AND rule=?2 AND id=?3")?;
            for id in ids {
                delete.execute(params![bus, rule, id])?;
            }
            Ok(Answer::ok(json!({"FailedEntryCount":0,"FailedEntries":[]})))
        }
        Mutation::Tags { arn, put, remove } => {
            let table = tag_table(&arn);
            let Some(mut current) = read_tags(tx, table, &arn)? else {
                return Ok(Answer::missing());
            };
            current
                .retain(|tag| !remove.contains(&tag.key) && !put.iter().any(|v| v.key == tag.key));
            current.extend(put);
            if !tags_valid(&current) {
                return Ok(Answer::invalid("Resource can have at most 50 valid tags"));
            }
            current.sort_by(|a, b| a.key.cmp(&b.key));
            tx.execute(
                &format!("UPDATE {table} SET tags=?1 WHERE arn=?2"),
                params![serde_json::to_string(&current)?, arn],
            )?;
            Ok(empty())
        }
    }
}

fn put_targets(
    tx: &Transaction<'_>,
    bus: &str,
    rule: &str,
    entries: Vec<TargetEntry>,
) -> Result<Answer> {
    if !has_rule(tx, bus, rule)? {
        return Ok(Answer::missing());
    }
    let entries = entries
        .into_iter()
        .map(|mut entry| -> Result<_> {
            if let Ok(target) = &entry.target
                && target.arn.starts_with("arn:aws:events:")
                && !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM buses WHERE arn=?1)",
                    [&target.arn],
                    |r| r.get::<_, bool>(0),
                )?
            {
                entry.target = Err(EntryError::new(
                    "ResourceNotFoundException",
                    "Destination event bus does not exist",
                ));
            }
            Ok(entry)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut stmt = tx.prepare_cached("SELECT id FROM targets WHERE bus=?1 AND rule=?2")?;
    let mut existing = stmt
        .query_map(params![bus, rule], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    // AWS's per-rule quota is checked before applying the batch.
    let new = entries
        .iter()
        .filter(|entry| entry.target.is_ok() && !existing.contains(&entry.id))
        .count();
    if existing.len() + new > 5 {
        return Ok(Answer::error(
            400,
            "LimitExceededException",
            "A rule can have at most five targets",
        ));
    }
    let mut failures = Vec::new();
    for entry in entries {
        match entry.target {
            Ok(target) => {
                tx.execute(
                    "INSERT INTO targets VALUES(?1,?2,?3,?4,?5)
                    ON CONFLICT(bus,rule,id) DO UPDATE SET arn=excluded.arn,target=excluded.target",
                    params![
                        bus,
                        rule,
                        target.id,
                        target.arn,
                        serde_json::to_string(&target)?
                    ],
                )?;
                existing.insert(target.id);
            }
            Err(error) => failures.push(json!({
                "TargetId":entry.id,"ErrorCode":error.error_code,"ErrorMessage":error.error_message
            })),
        }
    }
    Ok(Answer::ok(
        json!({"FailedEntryCount":failures.len(),"FailedEntries":failures}),
    ))
}

pub fn read(db: &Connection, operation: Read) -> Result<Answer> {
    match operation {
        Read::DescribeBus { name } => {
            let value = db
                .query_row(
                    "SELECT name,arn,description,created,modified FROM buses WHERE name=?1",
                    [&name],
                    bus_doc,
                )
                .optional()?;
            Ok(value.map_or_else(Answer::missing, |(_, doc)| Answer::ok(doc)))
        }
        Read::ListBuses { prefix, page } => {
            let mut stmt = db.prepare_cached(
                "SELECT name,arn,description,created,modified FROM buses
                WHERE name>?1 AND name GLOB (?2 || '*') ORDER BY name LIMIT ?3",
            )?;
            let rows = stmt
                .query_map(params![page.after, prefix, page.fetch()], bus_doc)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(page.answer("EventBuses", rows))
        }
        Read::DescribeRule { bus, name } => {
            let value = db
                .query_row(
                    "SELECT name,arn,bus,pattern,enabled,description,account FROM rules
                WHERE bus=?1 AND name=?2",
                    params![bus, name],
                    |r| rule_doc(r, true),
                )
                .optional()?;
            Ok(value.map_or_else(Answer::missing, |(_, doc)| Answer::ok(doc)))
        }
        Read::ListRules { bus, prefix, page } => {
            if !has_bus(db, &bus)? {
                return Ok(Answer::missing());
            }
            let mut stmt = db.prepare_cached(
                "SELECT name,arn,bus,pattern,enabled,description FROM rules
                WHERE bus=?1 AND name>?2 AND name GLOB (?3 || '*') ORDER BY name LIMIT ?4",
            )?;
            let rows = stmt
                .query_map(params![bus, page.after, prefix, page.fetch()], |r| {
                    rule_doc(r, false)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(page.answer("Rules", rows))
        }
        Read::ListRuleNamesByTarget { bus, arn, page } => {
            if !has_bus(db, &bus)? {
                return Ok(Answer::missing());
            }
            let mut stmt = db.prepare_cached(
                "SELECT DISTINCT rule FROM targets
                WHERE bus=?1 AND arn=?2 AND rule>?3 ORDER BY rule LIMIT ?4",
            )?;
            let rows = stmt
                .query_map(params![bus, arn, page.after, page.fetch()], |r| {
                    let name: String = r.get(0)?;
                    Ok((name.clone(), json!(name)))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(page.answer("RuleNames", rows))
        }
        Read::ListTargets { bus, rule, page } => {
            if !has_rule(db, &bus, &rule)? {
                return Ok(Answer::missing());
            }
            let mut stmt = db.prepare_cached(
                "SELECT id,target FROM targets
                WHERE bus=?1 AND rule=?2 AND id>?3 ORDER BY id LIMIT ?4",
            )?;
            let rows = stmt
                .query_map(params![bus, rule, page.after, page.fetch()], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .map(|(id, raw)| Ok((id, serde_json::from_str(&raw)?)))
                .collect::<Result<Vec<_>>>()?;
            Ok(page.answer("Targets", rows))
        }
        Read::ListTags { arn } => {
            let tags = read_tags(db, tag_table(&arn), &arn)?;
            Ok(tags.map_or_else(Answer::missing, |list| Answer::ok(json!({"Tags":list}))))
        }
    }
}

fn insert_optional(doc: &mut Value, key: &str, value: Option<String>) {
    if let Some(value) = value {
        doc[key] = json!(value);
    }
}

fn bus_doc(r: &rusqlite::Row<'_>) -> rusqlite::Result<(String, Value)> {
    let name: String = r.get(0)?;
    let mut doc = json!({"Name":name,"Arn":r.get::<_,String>(1)?});
    insert_optional(&mut doc, "Description", r.get(2)?);
    for (column, field) in [(3, "CreationTime"), (4, "LastModifiedTime")] {
        if let Some(value) = r.get::<_, Option<i64>>(column)? {
            doc[field] = json!(value as f64 / 1000.0);
        }
    }
    Ok((name, doc))
}

fn rule_doc(r: &rusqlite::Row<'_>, describe: bool) -> rusqlite::Result<(String, Value)> {
    let name: String = r.get(0)?;
    let mut doc = json!({"Name":name,"Arn":r.get::<_,String>(1)?,"EventBusName":r.get::<_,String>(2)?,
        "EventPattern":r.get::<_,String>(3)?,"State":if r.get::<_,bool>(4)? {"ENABLED"} else {"DISABLED"}});
    insert_optional(&mut doc, "Description", r.get(5)?);
    if describe {
        doc["CreatedBy"] = json!(r.get::<_, String>(6)?);
    }
    Ok((name, doc))
}

fn tag_table(arn: &str) -> &'static str {
    if arn.contains(":event-bus/") {
        "buses"
    } else {
        "rules"
    }
}

fn read_tags(db: &Connection, table: &str, arn: &str) -> Result<Option<Vec<Tag>>> {
    let raw: Option<String> = db
        .query_row(
            &format!("SELECT tags FROM {table} WHERE arn=?1"),
            [arn],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.map(|raw| serde_json::from_str(&raw)).transpose()?)
}
