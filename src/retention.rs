use crate::{
    cluster::Engine,
    model::now,
    store::{Answer, Command},
};
use anyhow::Result;
use rusqlite::{Connection, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::{Duration, Instant};

const BATCH: usize = 512;
const DAY_MS: i64 = 86_400_000;

// An archive reference pins the event for replay. Any outstanding or recently
// completed delivery pins its event and the whole attempt history.
const CAN_PRUNE: &str = "NOT EXISTS (SELECT 1 FROM archive_events a WHERE a.event_id=e.id)
    AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id=e.id
        AND (d.outcome IS NULL OR coalesce(d.finished,d.accepted)>=?1))";

// An active replay keeps its start-time retention window. Even if a row has
// since expired for new replays, preserve it while an active replay can use it.
const ARCHIVE_CUTOFF: &str = "min(?1-a.days*86400000, coalesce(
    (SELECT min(CAST(json_extract(r.request, '$.keep_after') AS INTEGER))
     FROM replays r WHERE r.archive=a.name AND r.state IN ('STARTING','RUNNING','CANCELLING')),
    ?1))";

#[derive(Deserialize, Serialize)]
pub struct ArchiveExpiry {
    time: i64,
    name: String,
}

fn expired_archive(db: &Connection, time: i64) -> Result<Option<ArchiveExpiry>> {
    use rusqlite::OptionalExtension;

    let name = db
        .prepare_cached(&format!(
            "SELECT a.name FROM archives a
         WHERE a.days>0 AND (
            SELECT min(e.captured) FROM archive_events e WHERE e.archive=a.name
         ) < {ARCHIVE_CUTOFF}
         ORDER BY (SELECT min(e.captured) FROM archive_events e WHERE e.archive=a.name)
            + a.days*86400000,a.name LIMIT 1"
        ))?
        .query_row([time], |row| row.get::<_, String>(0))
        .optional()?;
    Ok(name.map(|name| ArchiveExpiry { time, name }))
}

fn expire_archive(tx: &Transaction<'_>, expiry: ArchiveExpiry) -> Result<()> {
    tx.prepare_cached(&format!(
        "DELETE FROM archive_events WHERE archive=?2 AND seq IN (
            SELECT e.seq FROM archive_events e JOIN archives a ON a.name=e.archive
            WHERE e.archive=?2 AND a.days>0 AND e.captured < {ARCHIVE_CUTOFF}
            ORDER BY e.captured,e.seq LIMIT 1024
        )"
    ))?
    .execute(params![expiry.time, expiry.name])?;
    Ok(())
}

type Cursor = (i64, String);

struct Batch {
    next: Option<Cursor>,
    eligible: Vec<String>,
}

fn scan(db: &Connection, before: i64, cursor: Option<&Cursor>) -> Result<Batch> {
    let (time, id) = cursor.map_or((i64::MIN, ""), |(time, id)| (*time, id.as_str()));
    // Bound the history scanned even when most of it is pinned by archives.
    let mut stmt = db.prepare_cached(&format!(
        "WITH batch AS MATERIALIZED (
            SELECT id,accepted FROM events
            WHERE accepted<?1 AND (accepted,id)>(?2,?3)
            ORDER BY accepted,id LIMIT ?4
        )
        SELECT id,accepted,{CAN_PRUNE} FROM batch e ORDER BY accepted,id"
    ))?;
    let mut rows = stmt.query(params![before, time, id, BATCH])?;
    let mut count = 0;
    let mut last = None;
    let mut eligible = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        last = Some((row.get(1)?, id.clone()));
        if row.get::<_, bool>(2)? {
            eligible.push(id);
        }
        count += 1;
    }
    Ok(Batch {
        next: if count == BATCH { last } else { None },
        eligible,
    })
}

pub fn prune(
    tx: &Transaction<'_>,
    before: i64,
    ids: &[String],
    expiry: Option<ArchiveExpiry>,
) -> Result<Answer> {
    if let Some(expiry) = expiry {
        expire_archive(tx, expiry)?;
    }
    let mut event = tx.prepare_cached(&format!(
        "DELETE FROM events AS e WHERE accepted<?1 AND id=?2 AND {CAN_PRUNE}"
    ))?;
    let mut attempts = tx.prepare_cached(
        "DELETE FROM attempts WHERE id IN (SELECT id FROM deliveries WHERE event_id=?1)",
    )?;
    let mut deliveries = tx.prepare_cached("DELETE FROM deliveries WHERE event_id=?1")?;
    for id in ids {
        // Recheck against committed state. A concurrent or repeated proposal must
        // protect active work and references just like the leader's initial scan.
        if event.execute(params![before, id])? > 0 {
            attempts.execute([id])?;
            deliveries.execute([id])?;
        }
    }
    Ok(Answer::ok(json!({})))
}

pub async fn run(engine: Engine, days: u16) {
    let mut cursor = None;
    let mut delay = Duration::ZERO;
    loop {
        tokio::time::sleep(delay).await;
        if !engine.may_dispatch() {
            cursor = None;
            delay = Duration::from_secs(1);
            continue;
        }
        let started = Instant::now();
        let time = now();
        let before = time.saturating_sub(i64::from(days) * DAY_MS);
        let position = cursor.clone();
        let (batch, expiry) = match engine
            .db
            .run(move |db| {
                Ok((
                    scan(db, before, position.as_ref())?,
                    expired_archive(db, time)?,
                ))
            })
            .await
        {
            Ok(work) => work,
            Err(error) => {
                eprintln!("history retention scan failed: {error:#}");
                delay = Duration::from_secs(60);
                continue;
            }
        };
        let archiving = expiry.is_some();
        if (archiving || !batch.eligible.is_empty())
            && engine
                .write(Command::PruneHistory {
                    before,
                    ids: batch.eligible,
                    expiry,
                })
                .await
                .status
                != 200
        {
            delay = Duration::from_secs(1);
            continue;
        }
        cursor = batch.next;
        delay = if cursor.is_some() || archiving {
            // Leave time for client writes between maintenance batches. Bound
            // the pause by the work just performed, so fast batches can keep
            // up with the clustered publish path.
            started.elapsed().min(Duration::from_millis(25))
        } else {
            Duration::from_secs(60)
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_expiry_runs_in_batches_and_preserves_active_replay_window() -> Result<()> {
        let mut conn = Connection::open_in_memory()?;
        conn.execute_batch(crate::store::SCHEMA)?;
        conn.execute_batch(crate::archive::SCHEMA)?;
        let tx = conn.transaction()?;
        tx.execute_batch(
            r#"INSERT INTO archives VALUES ('finite','arn:finite','default','arn:source',NULL,NULL,1,0,2500),
            ('forever','arn:forever','default','arn:source',NULL,NULL,0,0,1);
            WITH RECURSIVE expired(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM expired WHERE n<2500)
            INSERT INTO archive_events SELECT 'finite',n,printf('event-%05d',n),0,n,0 FROM expired;
            INSERT INTO archive_events VALUES ('forever',1,'permanent',0,0,0);
            INSERT INTO replays(name,archive,state,started,request)
                VALUES ('r','finite','RUNNING',2500,'{"keep_after":2000}');"#,
        )?;
        let time = DAY_MS * 2;
        for expected in [1476, 501] {
            let expiry = expired_archive(&tx, time)?.expect("expired archive");
            prune(&tx, time - DAY_MS, &[], Some(expiry))?;
            assert_eq!(
                tx.query_row(
                    "SELECT count(*) FROM archive_events WHERE archive='finite'",
                    [],
                    |row| row.get::<_, i64>(0)
                )?,
                expected
            );
        }
        assert!(expired_archive(&tx, time)?.is_none());
        tx.execute("UPDATE replays SET state='COMPLETED'", [])?;
        let expiry = expired_archive(&tx, time)?.expect("replay no longer pins rows");
        prune(&tx, time - DAY_MS, &[], Some(expiry))?;
        assert!(expired_archive(&tx, time)?.is_none());
        assert_eq!(
            tx.query_row("SELECT event_id FROM archive_events", [], |row| row
                .get::<_, String>(0))?,
            "permanent"
        );
        Ok(())
    }

    #[test]
    fn pruning_keeps_archive_references_pending_work_and_recent_outcomes() -> Result<()> {
        let mut conn = Connection::open_in_memory()?;
        conn.execute_batch(crate::store::SCHEMA)?;
        conn.execute_batch(crate::archive::SCHEMA)?;
        let tx = conn.transaction()?;
        tx.execute_batch(
            "INSERT INTO events VALUES ('old','default',9,'{}'),('orphan','default',9,'{}'),
             ('pending','default',9,'{}'),('archived','default',9,'{}'),('new','default',50,'{}'),
             ('recent_delivery','default',9,'{}'),('pinned_later','default',9,'{}');
             INSERT INTO deliveries
                (id,event_id,rule_arn,accepted,target,destination,available,outcome,finished)
             VALUES ('complete','old','rule',9,'{}','destination',9,'delivered',15),
                    ('open','pending','rule',9,'{}','destination',60,NULL,NULL),
                    ('recent','recent_delivery','rule',9,'{}','destination',9,'delivered',50);
             INSERT INTO attempts VALUES ('complete',1,0,9,15,'accepted',NULL);
             INSERT INTO archive_events VALUES ('archive',1,'archived',9,9,0);",
        )?;
        let batch = scan(&tx, 20, None)?;
        assert_eq!(batch.eligible, ["old", "orphan", "pinned_later"]);
        tx.execute(
            "INSERT INTO archive_events VALUES ('archive',2,'pinned_later',9,9,0)",
            [],
        )?;
        let wire = crate::store::encode(&Command::PruneHistory {
            before: 20,
            ids: batch.eligible,
            expiry: None,
        })?;
        for _ in 0..2 {
            assert_eq!(
                crate::store::apply(&tx, crate::store::decode(&wire)?)?
                    .into_answer()
                    .status,
                200
            );
        }
        let mut names = tx.prepare("SELECT id FROM events ORDER BY id")?;
        assert_eq!(
            names
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?,
            [
                "archived",
                "new",
                "pending",
                "pinned_later",
                "recent_delivery"
            ]
        );
        assert_eq!(
            tx.query_row("SELECT count(*) FROM deliveries", [], |row| row
                .get::<_, i64>(0))?,
            2
        );
        assert_eq!(
            tx.query_row("SELECT count(*) FROM attempts", [], |row| row
                .get::<_, i64>(0))?,
            0
        );
        Ok(())
    }
}
