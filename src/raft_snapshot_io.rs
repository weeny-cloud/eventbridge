use crate::raft_storage::{Meta, get, get_bytes, put, put_bytes};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::{
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
};
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf},
    task::JoinHandle,
};

const PART_BYTES: usize = 1024 * 1024;

pub(super) struct Writer<'db> {
    db: &'db Connection,
    buffer: Vec<u8>,
    parts: usize,
    len: usize,
}

impl<'db> Writer<'db> {
    pub(super) fn new(db: &'db Connection) -> Result<Self> {
        db.execute(
            "DELETE FROM raft_meta WHERE key GLOB 'snapshot_part_*' OR key IN ('snapshot','snapshot_length')",
            [],
        )?;
        Ok(Self {
            db,
            buffer: Vec::with_capacity(PART_BYTES),
            parts: 0,
            len: 0,
        })
    }

    fn save_part(&mut self) -> Result<()> {
        put_bytes(
            self.db,
            &format!("snapshot_part_{}", self.parts),
            &self.buffer,
        )?;
        self.parts += 1;
        self.buffer.clear();
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<()> {
        if self.parts == 0 {
            put_bytes(self.db, "snapshot", &self.buffer)
        } else {
            self.save_part()?;
            put(self.db, "snapshot_length", &self.len)
        }
    }
}

impl Write for Writer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.buffer.len() == PART_BYTES {
            self.save_part().map_err(io::Error::other)?;
        }
        let count = bytes.len().min(PART_BYTES - self.buffer.len());
        self.buffer.extend_from_slice(&bytes[..count]);
        self.len += count;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub enum SnapshotData {
    Incoming(File),
    Stored(StoredSnapshot),
}

impl SnapshotData {
    pub(super) fn open(path: &Path) -> Result<Option<(Meta, Self)>> {
        // Keep this WAL read transaction pinned to the snapshot and its parts.
        // Do not read any payload until Raft actually streams the snapshot.
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.execute_batch("BEGIN")?;
        let Some(meta) = get(&db, "snapshot_meta")? else {
            return Ok(None);
        };
        let legacy: Option<(i64, u64)> = db
            .query_row(
                "SELECT rowid,length(value) FROM raft_meta WHERE key='snapshot'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (rowid, len) = match legacy {
            Some((rowid, len)) => (Some(rowid), len),
            None => (
                None,
                get(&db, "snapshot_length")?
                    .ok_or_else(|| anyhow::anyhow!("snapshot data missing"))?,
            ),
        };
        let snapshot = StoredSnapshot {
            db: Arc::new(Mutex::new(db)),
            rowid,
            len,
            position: 0,
            cached: None,
            pending: None,
        };
        Ok(Some((meta, Self::Stored(snapshot))))
    }
}

type Chunk = (u64, Vec<u8>);

pub struct StoredSnapshot {
    db: Arc<Mutex<Connection>>,
    rowid: Option<i64>,
    len: u64,
    position: u64,
    cached: Option<Chunk>,
    pending: Option<JoinHandle<io::Result<Chunk>>>,
}

pub(super) trait SnapshotSource: Read + Seek + Send {}
impl<T: Read + Seek + Send> SnapshotSource for T {}

impl Read for StoredSnapshot {
    fn read(&mut self, mut buf: &mut [u8]) -> io::Result<usize> {
        if self.position >= self.len || buf.is_empty() {
            return Ok(0);
        }
        let offset = self.position / PART_BYTES as u64 * PART_BYTES as u64;
        if self
            .cached
            .as_ref()
            .is_none_or(|(cached, _)| *cached != offset)
        {
            let db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("snapshot reader lock poisoned"))?;
            self.cached = Some((
                offset,
                read_part(&db, self.rowid, offset, self.len).map_err(io::Error::other)?,
            ));
        }
        let (_, bytes) = self.cached.as_ref().unwrap();
        let count = buf.write(&bytes[(self.position - offset) as usize..])?;
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for StoredSnapshot {
    fn seek(&mut self, seek: SeekFrom) -> io::Result<u64> {
        let position = match seek {
            SeekFrom::Start(pos) => Some(pos),
            SeekFrom::End(delta) => self.len.checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
        };
        self.position = position.ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(self.position)
    }
}

fn read_part(db: &Connection, rowid: Option<i64>, offset: u64, len: u64) -> Result<Vec<u8>> {
    let size = (len - offset).min(PART_BYTES as u64) as usize;
    if let Some(rowid) = rowid {
        let mut contents = vec![0; size];
        db.blob_open("main", "raft_meta", "value", rowid, true)?
            .read_at_exact(&mut contents, usize::try_from(offset)?)?;
        return Ok(contents);
    }
    let index = offset / PART_BYTES as u64;
    let part = get_bytes(db, &format!("snapshot_part_{index}"))?
        .ok_or_else(|| anyhow::anyhow!("snapshot part {index} missing"))?;
    ensure!(part.len() == size, "invalid snapshot part length");
    Ok(part)
}

impl AsyncRead for SnapshotData {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let state = match self.get_mut() {
            Self::Incoming(file) => return Pin::new(file).poll_read(cx, buf),
            Self::Stored(state) => state,
        };
        while state.position < state.len && buf.remaining() != 0 {
            let offset = state.position / PART_BYTES as u64 * PART_BYTES as u64;
            if let Some((cached, bytes)) = &state.cached
                && *cached == offset
            {
                let start = (state.position - offset) as usize;
                let count = (bytes.len() - start).min(buf.remaining());
                buf.put_slice(&bytes[start..start + count]);
                state.position += count as u64;
                return Poll::Ready(Ok(()));
            }
            let pending = state.pending.get_or_insert_with(|| {
                let (db, rowid, len) = (state.db.clone(), state.rowid, state.len);
                tokio::task::spawn_blocking(move || {
                    let db = db
                        .lock()
                        .map_err(|_| io::Error::other("snapshot reader lock poisoned"))?;
                    let bytes = read_part(&db, rowid, offset, len).map_err(io::Error::other)?;
                    Ok((offset, bytes))
                })
            });
            let result = ready!(Pin::new(pending).poll(cx));
            state.pending = None;
            state.cached = Some(result.map_err(io::Error::other)??);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for SnapshotData {
    fn start_seek(self: Pin<&mut Self>, seek: SeekFrom) -> io::Result<()> {
        match self.get_mut() {
            Self::Incoming(file) => Pin::new(file).start_seek(seek),
            Self::Stored(state) => state.seek(seek).map(|_| ()),
        }
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        match self.get_mut() {
            Self::Incoming(file) => Pin::new(file).poll_complete(cx),
            Self::Stored(state) => Poll::Ready(Ok(state.position)),
        }
    }
}

impl AsyncWrite for SnapshotData {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Incoming(file) => Pin::new(file).poll_write(cx, buf),
            Self::Stored(_) => Poll::Ready(Err(io::ErrorKind::PermissionDenied.into())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Incoming(file) => Pin::new(file).poll_flush(cx),
            Self::Stored(_) => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Incoming(file) => Pin::new(file).poll_shutdown(cx),
            Self::Stored(_) => Poll::Ready(Ok(())),
        }
    }
}

#[cfg(test)]
pub(crate) const TEST_PART_BYTES: usize = PART_BYTES;
