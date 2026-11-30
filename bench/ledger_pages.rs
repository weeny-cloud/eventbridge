// Reapply every committed command from a settled benchmark voter, one transaction per
// command, so both layouts see the same input and transaction boundaries.
use super::*;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, env, fs, time::Instant};

#[test]
#[ignore = "run with bench/native.sh --ledger on captured fixture logs"]
fn replay_pages() -> Result<()> {
    let source = Connection::open_with_flags(
        env::var("LEDGER_SOURCE")?,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let dir = std::path::PathBuf::from(env::var("LEDGER_REPLAY")?);
    fs::create_dir(&dir)?;
    let path = dir.join("replay.sqlite");
    let store = Database::open(&path)?;
    let arn: String = source.query_row("SELECT arn FROM buses WHERE name='default'", [], |r| {
        r.get(0)
    })?;
    store.seed_default(&arn)?;
    let mut db = store.0.lock().unwrap();
    db.execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA wal_checkpoint(TRUNCATE);")?;
    let page_bytes: u64 = db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    let wal = dir.join("replay.sqlite-wal");
    let mut previous_frames = 0;
    let mut samples: BTreeMap<String, Vec<(u64, u128)>> = BTreeMap::new();
    let applied: Vec<u8> =
        source.query_row("SELECT value FROM raft_meta WHERE key='applied'", [], |r| {
            r.get(0)
        })?;
    let last = serde_json::from_slice::<Value>(&applied)?["index"]
        .as_u64()
        .unwrap();
    let mut logs = source.prepare("SELECT idx,entry FROM raft_log WHERE idx<=?1 ORDER BY idx")?;
    let mut rows = logs.query([last])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let index: u64 = row.get(0)?;
        ensure!(index == count, "profile requires an unpurged log");
        count += 1;
        let mut entry: Value = serde_json::from_slice(&row.get::<_, Vec<u8>>(1)?)?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO raft_meta VALUES('applied',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            [serde_json::to_vec(&entry["log_id"])?],
        )?;
        let kind = if let Some(raw) = entry["payload"].get_mut("Normal") {
            let kind = raw
                .as_object()
                .and_then(|m| m.keys().next())
                .ok_or_else(|| anyhow::anyhow!("missing command kind"))?
                .clone();
            // Use the native command when available. Only the old layout needs
            // to expand a group, retaining the original transaction boundary.
            let commands = match serde_json::from_value::<Command>(raw.clone()) {
                Ok(command) => vec![command],
                Err(_) if kind == "PublishGroup" => {
                    let batches = raw["PublishGroup"]
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("invalid publish group"))?;
                    ensure!(!batches.is_empty(), "empty publish group");
                    batches
                        .iter()
                        .map(|batch| serde_json::from_value(json!({"Publish":batch})))
                        .collect::<serde_json::Result<_>>()?
                }
                Err(err) => return Err(err.into()),
            };
            for cmd in commands {
                let reply = serde_json::to_value(apply(&tx, cmd)?)?;
                let ok = if let Some(answers) = reply.get("Group").and_then(Value::as_array) {
                    answers.iter().all(|answer| answer["status"] == 200)
                } else if reply.get("Dispatch").is_some_and(Value::is_array) {
                    true
                } else {
                    reply
                        .get("status")
                        .or_else(|| reply.pointer("/Api/status"))
                        .is_some_and(|status| status == 200)
                };
                ensure!(ok, "unexpected fixture command response for {kind}");
            }
            kind
        } else {
            "Raft metadata".into()
        };
        let start = Instant::now();
        tx.commit()?;
        let commit_us = start.elapsed().as_micros();
        let frames = fs::metadata(&wal)?.len().saturating_sub(32) / (page_bytes + 24);
        samples
            .entry(kind)
            .or_default()
            .push((frames - previous_frames, commit_us));
        previous_frames = frames;
    }
    ensure!(count == last + 1);
    let mut hashes = BTreeMap::new();
    for (table, columns) in SNAPSHOT_TABLES {
        let hash = |db: &Connection| -> Result<String> {
            let logical_attempts: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ledger_attempts' AND type='view')", [], |r|r.get(0))?;
            let source_table = if *table == "attempts" && logical_attempts {
                "ledger_attempts"
            } else {
                table
            };
            let mut h = Sha256::new();
            let mut q = db.prepare(&format!(
                "SELECT {columns} FROM {source_table} ORDER BY {columns}"
            ))?;
            let fields = q.column_count();
            let mut rows = q.query([])?;
            while let Some(row) = rows.next()? {
                for i in 0..fields {
                    let raw = row.get_ref(i)?;
                    h.update(format!("{raw:?}").as_bytes());
                    h.update([0]);
                }
            }
            Ok(hex::encode(h.finalize()))
        };
        let digest = hash(&db)?;
        ensure!(
            digest == hash(&source)?,
            "different logical contents for {table}"
        );
        hashes.insert(*table, digest);
    }
    fs::write(
        env::var("LEDGER_RESULT")?,
        serde_json::to_vec(&json!({
            "page_size":page_bytes,"sample_format":["wal_frames","commit_us"],"commands":samples,"table_sha256":hashes
        }))?,
    )?;
    Ok(())
}
