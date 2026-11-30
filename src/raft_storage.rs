use crate::raft_snapshot_io::{self, SnapshotData};
use crate::store::{self, Answer, Applied, Command, Database, decode, encode};
use anyhow::Result;
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
    Vote,
    storage::{LogFlushed, RaftLogStorage, RaftStateMachine},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, Seek},
    ops::{Bound, RangeBounds},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

openraft::declare_raft_types!(pub TypeConfig: D = Command, R = Applied, SnapshotData = SnapshotData);

pub type Raft = openraft::Raft<TypeConfig>;
type Membership = StoredMembership<u64, BasicNode>;
pub(super) type Meta = SnapshotMeta<u64, BasicNode>;
type StoreResult<T> = Result<T, StorageError<u64>>;

fn storage_error(err: anyhow::Error) -> StorageError<u64> {
    StorageIOError::new(
        ErrorSubject::Store,
        ErrorVerb::Read,
        &std::io::Error::other(format!("{err:#}")),
    )
    .into()
}

#[derive(Clone)]
pub struct Storage {
    writer: Database,
    reader: Database,
    path: PathBuf,
    commits: tokio::sync::mpsc::Sender<CommitRequest>,
}

impl Storage {
    pub fn new(writer: Database, path: &std::path::Path) -> Result<Self> {
        let reader = Database::open_reader(path)?;
        let (commits, inbox) = tokio::sync::mpsc::channel(4);
        let db = writer.clone();
        std::thread::Builder::new()
            .name("raft-commit".into())
            .spawn(move || commit_worker(db, inbox))?;
        Ok(Self {
            writer,
            reader,
            path: path.to_owned(),
            commits,
        })
    }

    async fn commit(&self, operation: LogWrite) -> Result<Vec<Applied>> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.commits
            .send(CommitRequest { operation, reply })
            .await
            .map_err(|_| anyhow::anyhow!("Raft writer stopped"))?;
        result.await?.map_err(anyhow::Error::msg)
    }

    // The OpenRaft trait fixes the RPC and storage error types.
    #[allow(clippy::result_large_err)]
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> StoreResult<T> {
        self.writer.run(f).await.map_err(storage_error)
    }
}

pub(super) fn get_bytes(db: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(db
        .query_row("SELECT value FROM raft_meta WHERE key=?1", [key], |r| {
            r.get(0)
        })
        .optional()?)
}
pub(super) fn put_bytes(db: &Connection, key: &str, value: &[u8]) -> Result<()> {
    db.execute(
        "INSERT INTO raft_meta VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    Ok(())
}
pub(super) fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> Result<Option<T>> {
    get_bytes(db, key)?.map(|bytes| decode(&bytes)).transpose()
}
pub(super) fn put<T: Serialize>(db: &Connection, key: &str, value: &T) -> Result<()> {
    put_bytes(db, key, &encode(value)?)
}

fn temp_snapshot(dir: &Path) -> Result<File> {
    let path = dir.join(format!(".raft-snapshot-{}", uuid::Uuid::new_v4()));
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(&path)?;
    // The file is a transfer buffer. Committed snapshots live in SQLite.
    fs::remove_file(path)?;
    Ok(file)
}

enum LogWrite {
    Append(Vec<Entry<TypeConfig>>),
    Apply(Vec<Entry<TypeConfig>>),
}

impl LogWrite {
    fn execute(self, tx: &rusqlite::Transaction<'_>) -> Result<Vec<Applied>> {
        match self {
            Self::Append(entries) => {
                let mut stmt = tx.prepare_cached("INSERT INTO raft_log VALUES(?1,?2) ON CONFLICT(idx) DO UPDATE SET entry=excluded.entry")?;
                for entry in entries {
                    stmt.execute(params![entry.log_id.index, encode(&entry)?])?;
                }
                Ok(Vec::new())
            }
            Self::Apply(entries) => {
                let mut results = Vec::with_capacity(entries.len());
                if let Some(last) = entries.last() {
                    put(tx, "applied", &last.log_id)?;
                }
                for entry in entries {
                    let answer = match entry.payload {
                        EntryPayload::Blank => Applied::Api(Answer::ok(serde_json::Value::Null)),
                        EntryPayload::Membership(m) => {
                            put(tx, "membership", &Membership::new(Some(entry.log_id), m))?;
                            Applied::Api(Answer::ok(serde_json::Value::Null))
                        }
                        EntryPayload::Normal(command) => store::apply(tx, command)?,
                    };
                    results.push(answer);
                }
                Ok(results)
            }
        }
    }
}

struct CommitRequest {
    operation: LogWrite,
    reply: tokio::sync::oneshot::Sender<Result<Vec<Applied>, String>>,
}

// Only already committed state-machine work is eligible for Apply. A concurrent
// append can share the same fsync; both callers get their answers after commit.
fn commit_worker(db: Database, mut inbox: tokio::sync::mpsc::Receiver<CommitRequest>) {
    while let Some(first) = inbox.blocking_recv() {
        let mut requests = vec![first];
        while let Ok(next) = inbox.try_recv() {
            requests.push(next);
        }
        let (operations, replies): (Vec<_>, Vec<_>) =
            requests.into_iter().map(|r| (r.operation, r.reply)).unzip();
        let commit = db.with_connection(|conn| {
            let tx = conn.transaction()?;
            let results = operations
                .into_iter()
                .map(|op| op.execute(&tx))
                .collect::<Result<Vec<_>>>()?;
            tx.commit()?;
            Ok(results)
        });
        match commit {
            Ok(results) => {
                for (reply, result) in replies.into_iter().zip(results) {
                    let _ = reply.send(Ok(result));
                }
            }
            Err(err) => {
                for reply in replies {
                    let _ = reply.send(Err(format!("{err:#}")));
                }
            }
        }
    }
}

impl RaftLogReader<TypeConfig> for Storage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> StoreResult<Vec<Entry<TypeConfig>>> {
        let start = match range.start_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) => x.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) if *x == 0 => return Ok(Vec::new()),
            Bound::Excluded(x) => x - 1,
            Bound::Unbounded => i64::MAX as u64,
        };
        if start > i64::MAX as u64 || end < start {
            return Ok(Vec::new());
        }
        self.read_range(start, end, usize::MAX)
            .await
            .map_err(storage_error)
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> StoreResult<Vec<Entry<TypeConfig>>> {
        if start >= end {
            return Ok(Vec::new());
        }
        self.read_range(start, end - 1, 256 * 1024)
            .await
            .map_err(storage_error)
    }
}

impl Storage {
    async fn read_range(
        &self,
        start: u64,
        end: u64,
        byte_limit: usize,
    ) -> Result<Vec<Entry<TypeConfig>>> {
        self.reader
            .run(move |db| {
                let mut stmt = db.prepare_cached(
                    "SELECT entry FROM raft_log WHERE idx BETWEEN ?1 AND ?2 ORDER BY idx",
                )?;
                let mut rows = stmt.query(params![start, end.min(i64::MAX as u64)])?;
                let mut out = Vec::new();
                let mut remaining = byte_limit;
                while let Some(row) = rows.next()? {
                    let raw = row.get_ref(0)?.as_blob()?;
                    if !out.is_empty() && raw.len() > remaining {
                        break;
                    }
                    remaining = remaining.saturating_sub(raw.len());
                    out.push(decode(raw)?);
                }
                Ok(out)
            })
            .await
    }
}

impl RaftLogStorage<TypeConfig> for Storage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> StoreResult<LogState<TypeConfig>> {
        self.run(|db| {
            let last_purged_log_id = get(db, "purged")?;
            let last = db
                .query_row(
                    "SELECT entry FROM raft_log ORDER BY idx DESC LIMIT 1",
                    [],
                    |r| r.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            let last_log_id = match last {
                Some(raw) => Some(decode::<Entry<TypeConfig>>(&raw)?.log_id),
                None => last_purged_log_id,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> StoreResult<()> {
        let vote = *vote;
        self.run(move |db| put(db, "vote", &vote)).await
    }
    async fn read_vote(&mut self) -> StoreResult<Option<Vote<u64>>> {
        self.run(|db| get(db, "vote")).await
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> StoreResult<()>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let result = self
            .commit(LogWrite::Append(entries.into_iter().collect()))
            .await
            .map(|_| ())
            .map_err(storage_error);
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|err| std::io::Error::other(err.to_string())),
        );
        result
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db| {
            db.execute("DELETE FROM raft_log WHERE idx>=?1", [log_id.index])?;
            Ok(())
        })
        .await
    }
    async fn purge(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db| {
            let tx = db.transaction()?;
            put(&tx, "purged", &log_id)?;
            tx.execute("DELETE FROM raft_log WHERE idx<=?1", [log_id.index])?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for Storage {
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> StoreResult<(Option<LogId<u64>>, Membership)> {
        self.run(|db| {
            Ok((
                get(db, "applied")?,
                get(db, "membership")?.unwrap_or_default(),
            ))
        })
        .await
    }

    async fn apply<I>(&mut self, entries: I) -> StoreResult<Vec<Applied>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        self.commit(LogWrite::Apply(entries.into_iter().collect()))
            .await
            .map_err(storage_error)
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn begin_receiving_snapshot(&mut self) -> StoreResult<Box<SnapshotData>> {
        let path = self.path.clone();
        let file = tokio::task::spawn_blocking(move || {
            temp_snapshot(path.parent().unwrap_or(Path::new(".")))
        })
        .await
        .map_err(|err| storage_error(err.into()))?
        .map_err(storage_error)?;
        Ok(Box::new(SnapshotData::Incoming(tokio::fs::File::from_std(
            file,
        ))))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<SnapshotData>,
    ) -> StoreResult<()> {
        let meta = meta.clone();
        let mut file: Box<dyn raft_snapshot_io::SnapshotSource> = match *snapshot {
            SnapshotData::Incoming(file) => Box::new(file.into_std().await),
            SnapshotData::Stored(snapshot) => Box::new(snapshot),
        };
        self.run(move |db| {
            file.rewind()?;
            let tx = db.transaction()?;
            crate::raft_snapshot::read(BufReader::new(&mut file), &tx)?;
            if let Some(id) = meta.last_log_id {
                put(&tx, "applied", &id)?;
            } else {
                tx.execute("DELETE FROM raft_meta WHERE key='applied'", [])?;
            }
            put(&tx, "membership", &meta.last_membership)?;
            put(&tx, "snapshot_meta", &meta)?;
            file.rewind()?;
            let mut writer = raft_snapshot_io::Writer::new(&tx)?;
            std::io::copy(&mut file, &mut writer)?;
            writer.finish()?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> StoreResult<Option<Snapshot<TypeConfig>>> {
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            Ok(SnapshotData::open(&path)?.map(|(meta, snapshot)| Snapshot {
                meta,
                snapshot: Box::new(snapshot),
            }))
        })
        .await
        .map_err(|err| storage_error(err.into()))?
        .map_err(storage_error)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Storage {
    async fn build_snapshot(&mut self) -> StoreResult<Snapshot<TypeConfig>> {
        let path = self.path.clone();
        self.run(move |db| {
            let tx = db.transaction()?;
            let last_log_id = get::<LogId<u64>>(&tx, "applied")?;
            let meta = Meta {
                last_log_id,
                last_membership: get(&tx, "membership")?.unwrap_or_default(),
                snapshot_id: format!(
                    "{}-{}",
                    last_log_id.map_or(0, |id| id.index),
                    uuid::Uuid::new_v4()
                ),
            };
            let mut writer = raft_snapshot_io::Writer::new(&tx)?;
            crate::raft_snapshot::write(&mut writer, &tx)?;
            writer.finish()?;
            put(&tx, "snapshot_meta", &meta)?;
            tx.commit()?;
            let (_, snapshot) = SnapshotData::open(&path)?
                .ok_or_else(|| anyhow::anyhow!("committed snapshot missing"))?;
            Ok(Snapshot {
                meta,
                snapshot: Box::new(snapshot),
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft_snapshot_io::TEST_PART_BYTES as SNAPSHOT_PART_BYTES;
    use openraft::testing::{StoreBuilder, Suite};
    use std::io::Write;

    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct Builder;

    impl StoreBuilder<TypeConfig, Storage, Storage, Scratch> for Builder {
        async fn build(&self) -> StoreResult<(Scratch, Storage, Storage)> {
            let path =
                std::env::temp_dir().join(format!("eventbridge-raft-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&path).map_err(|e| storage_error(e.into()))?;
            let guard = Scratch(path);
            let storage = Storage::new(
                Database::open(&guard.0.join("raft.sqlite")).map_err(storage_error)?,
                &guard.0.join("raft.sqlite"),
            )
            .map_err(storage_error)?;
            Ok((guard, storage.clone(), storage))
        }
    }

    fn entry(index: u64, padding: usize) -> Entry<TypeConfig> {
        serde_json::from_value(serde_json::json!({
            "log_id":{"leader_id":{"term":1,"node_id":1},"index":index},
            "payload":{"Normal":{"Publish":{"time":1,"entries":[{"Ok":{
                "id":index.to_string(),"bus":"default","event":{"padding":"x".repeat(padding)}
            }}]}}}
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn replication_reads_contiguous_prefix_and_makes_progress_on_large_entries() {
        let (_guard, mut store, _) = Builder.build().await.unwrap();
        let entries = vec![
            entry(1, 100),
            entry(2, 100),
            entry(3, 300_000),
            entry(4, 100),
        ];
        store.commit(LogWrite::Append(entries)).await.unwrap();
        for (start, end, expected) in [
            (1, 5, vec![1, 2]),
            (3, 5, vec![3]),
            (4, 5, vec![4]),
            (5, 5, vec![]),
        ] {
            let entries = store.limited_get_log_entries(start, end).await.unwrap();
            assert_eq!(
                entries.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
                expected
            );
        }
        assert_eq!(store.try_get_log_entries(1..5).await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn shared_commit_rolls_back_both_operations_on_failure() {
        let (_guard, store, _) = Builder.build().await.unwrap();
        store.run(|db| {
            db.execute_batch("CREATE TRIGGER fail_fixture BEFORE INSERT ON raft_log BEGIN SELECT RAISE(ABORT,'fixture failure'); END")?;
            Ok(())
        }).await.unwrap();
        let (queue, receiver) = tokio::sync::mpsc::channel(2);
        let mut results = Vec::new();
        for operation in [
            LogWrite::Apply(vec![entry(1, 1)]),
            LogWrite::Append(vec![entry(2, 1)]),
        ] {
            let (reply, result) = tokio::sync::oneshot::channel();
            queue.try_send(CommitRequest { operation, reply }).unwrap();
            results.push(result);
        }
        drop(queue);
        let db = store.writer.clone();
        tokio::task::spawn_blocking(move || commit_worker(db, receiver))
            .await
            .unwrap();
        for result in results {
            assert!(
                result
                    .await
                    .unwrap()
                    .is_err_and(|message| message.contains("fixture failure"))
            );
        }
        store
            .run(|db| {
                assert!(get_bytes(db, "applied")?.is_none());
                assert_eq!(
                    db.query_row("SELECT count(*) FROM events", [], |r| r.get::<_, u64>(0))?,
                    0
                );
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn snapshot_parts_replace_legacy_data_atomically() {
        let (_guard, store, _) = Builder.build().await.unwrap();
        store
            .run(move |db| {
                let write = |db: &Connection, data: &[u8]| -> Result<()> {
                    let mut writer = raft_snapshot_io::Writer::new(db)?;
                    writer.write_all(data)?;
                    writer.finish()
                };
                let load = |db: &Connection| -> Result<Vec<u8>> {
                    if let Some(bytes) = get_bytes(db, "snapshot")? {
                        return Ok(bytes);
                    }
                    let len: usize = get(db, "snapshot_length")?.unwrap();
                    let mut bytes = Vec::new();
                    for index in 0..len.div_ceil(SNAPSHOT_PART_BYTES) {
                        bytes.extend(get_bytes(db, &format!("snapshot_part_{index}"))?.unwrap());
                    }
                    Ok(bytes)
                };
                let tx = db.transaction()?;
                put_bytes(&tx, "snapshot", b"legacy")?;
                tx.commit()?;
                assert_eq!(load(db)?, b"legacy");
                let data = vec![42; SNAPSHOT_PART_BYTES * 2 + 37];
                let tx = db.transaction()?;
                write(&tx, &data)?;
                tx.commit()?;
                assert_eq!(load(db)?, data);
                let tx = db.transaction()?;
                write(&tx, b"replacement")?;
                tx.rollback()?;
                assert_eq!(load(db)?, data);
                let tx = db.transaction()?;
                write(&tx, b"small")?;
                tx.commit()?;
                assert_eq!(load(db)?, b"small");
                assert!(get_bytes(db, "snapshot_part_0")?.is_none());
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn installs_large_legacy_snapshots_and_keeps_previous_state_on_error() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (_guard, mut store, _) = Builder.build().await?;
        let mut contents = serde_json::json!({
            "attempts": [], "buses": [], "deliveries": [], "rules": [], "targets": [],
            "events": [["legacy-event", "default", "1", serde_json::json!({"detail":"a".repeat(SNAPSHOT_PART_BYTES * 2)}).to_string()]]
        });
        let legacy = serde_json::to_vec(&contents)?;
        let mut received = store.begin_receiving_snapshot().await?;
        for part in legacy.chunks(128 * 1024) {
            received.write_all(part).await?;
        }
        received.flush().await?;
        let meta = Meta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: "legacy".to_string(),
        };
        store.install_snapshot(&meta, received).await?;
        let mut saved = store.get_current_snapshot().await?.unwrap();
        let mut round_trip = Vec::new();
        saved.snapshot.read_to_end(&mut round_trip).await?;
        assert_eq!(round_trip, legacy);
        let mut rebuilt = store.build_snapshot().await?;
        let mut current = Vec::new();
        rebuilt.snapshot.read_to_end(&mut current).await?;
        let current: serde_json::Value = serde_json::from_slice(&current)?;
        assert_eq!(current["events"], contents["events"]);
        assert_eq!(current["archives"], serde_json::json!([]));

        // The last table fails after the incoming event is inserted. Both the
        // stored snapshot and the visible state must keep their previous versions.
        contents["events"][0][0] = serde_json::json!("replaced");
        let mut malformed = serde_json::to_vec(&contents)?;
        malformed.pop();
        malformed.extend_from_slice(br#","targets":[["too few columns"]]}"#);
        let mut received = store.begin_receiving_snapshot().await?;
        received.write_all(&malformed).await?;
        received.flush().await?;
        assert!(store.install_snapshot(&meta, received).await.is_err());
        assert_eq!(
            store.get_current_snapshot().await?.unwrap().meta,
            rebuilt.meta
        );
        store
            .run(|db| {
                let id: String = db.query_row("SELECT id FROM events", [], |row| row.get(0))?;
                assert_eq!(id, "legacy-event");
                Ok(())
            })
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn reads_a_large_single_blob_across_a_snapshot_replacement() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        let (_guard, mut store, _) = Builder.build().await?;
        let old = store
            .run(|db| {
                let meta = Meta {
                    last_log_id: None,
                    last_membership: StoredMembership::default(),
                    snapshot_id: "existing".to_string(),
                };
                let tx = db.transaction()?;
                put(&tx, "snapshot_meta", &meta)?;
                let mut bytes = vec![18u8; SNAPSHOT_PART_BYTES];
                bytes.extend_from_slice(b"boundary");
                put_bytes(&tx, "snapshot", &bytes)?;
                tx.commit()?;
                Ok(bytes)
            })
            .await?;
        let mut saved = store.get_current_snapshot().await?.unwrap();
        let mut replacement = store.build_snapshot().await?;
        assert_ne!(saved.meta.snapshot_id, replacement.meta.snapshot_id);
        let tail = saved.snapshot.seek(std::io::SeekFrom::End(-10)).await?;
        let mut bytes = [0u8; 10];
        saved.snapshot.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, &old[tail as usize..]);
        saved.snapshot.seek(std::io::SeekFrom::Start(0)).await?;
        let mut all = Vec::new();
        saved.snapshot.read_to_end(&mut all).await?;
        assert_eq!(all, old);
        let mut contents = Vec::new();
        replacement.snapshot.read_to_end(&mut contents).await?;
        assert!(serde_json::from_slice::<serde_json::Value>(&contents).is_ok());
        Ok(())
    }

    #[test]
    fn openraft_storage_conformance() {
        Suite::test_all(Builder).unwrap();
    }
}
