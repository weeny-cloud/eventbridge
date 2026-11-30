//! Group queued publishes while preserving each caller's apply result.
use crate::raft_storage::Raft;
use crate::store::{Answer, Applied, Command, PublishBatch};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

const GROUP_BYTES: usize = 256 * 1024;
const GROUP_REQUESTS: usize = 16;
const IN_FLIGHT: usize = 2;

// The envelope already holds encoded JSON. For the other strings, six bytes
// per UTF-8 byte bounds JSON escaping (including control characters).
fn group_bytes(batch: &PublishBatch) -> usize {
    let mut bytes = 128; // variant wrapper, array, and timestamp
    for entry in &batch.entries {
        bytes += 96
            + match entry {
                Ok(event) => event.event.get().len() + 6 * (event.id.len() + event.bus.len()),
                Err(error) => 6 * (error.error_code.len() + error.error_message.len()),
            };
    }
    bytes
}

struct Request {
    batch: PublishBatch,
    bytes: usize,
    reply: oneshot::Sender<Answer>,
}

struct Active<'a>(&'a AtomicUsize);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Clone)]
pub struct Publisher {
    queue: mpsc::Sender<Request>,
    active: Arc<AtomicUsize>,
    slots: Arc<Semaphore>,
}

impl Publisher {
    pub fn new(raft: Raft) -> Self {
        let (queue, rx) = mpsc::channel(64);
        let slots = Arc::new(Semaphore::new(IN_FLIGHT));
        tokio::spawn(run(raft, rx, slots.clone()));
        Self {
            queue,
            active: Arc::default(),
            slots,
        }
    }

    pub async fn submit(&self, raft: &Raft, batch: PublishBatch) -> Answer {
        let bytes = group_bytes(&batch);
        if bytes > GROUP_BYTES {
            let Ok(slot) = self.slots.clone().acquire_owned().await else {
                return Answer::unavailable();
            };
            return write_one(raft, batch, slot).await;
        }
        let idle = self.active.fetch_add(1, Ordering::AcqRel) == 0;
        let _active = Active(&self.active);
        if idle && let Ok(slot) = self.slots.clone().try_acquire_owned() {
            return write_one(raft, batch, slot).await;
        }
        let (reply, result) = oneshot::channel();
        if self
            .queue
            .send(Request {
                batch,
                bytes,
                reply,
            })
            .await
            .is_err()
        {
            return Answer::unavailable();
        }
        result.await.unwrap_or_else(|_| Answer::unavailable())
    }
}

async fn write_one(raft: &Raft, batch: PublishBatch, slot: OwnedSemaphorePermit) -> Answer {
    let Ok(result) = raft.client_write_ff(Command::PublishAwsV2(batch)).await else {
        return Answer::unavailable();
    };
    // A caller can time out after Raft accepts the proposal. The task retains
    // the slot until Raft reports the outcome even when the caller goes away.
    tokio::spawn(async move {
        let _slot = slot;
        match result.await {
            Ok(Ok(response)) => response.data.into_answer(),
            _ => Answer::unavailable(),
        }
    })
    .await
    .unwrap_or_else(|_| Answer::unavailable())
}

async fn run(raft: Raft, mut inbox: mpsc::Receiver<Request>, slots: Arc<Semaphore>) {
    let mut pending = None;
    let mut writes = JoinSet::new();
    loop {
        if writes.len() == IN_FLIGHT {
            writes.join_next().await;
        }
        while writes.try_join_next().is_some() {}
        let first = match pending.take() {
            Some(request) => request,
            None => match inbox.recv().await {
                Some(request) => request,
                None => break,
            },
        };
        if first.reply.is_closed() {
            continue;
        }
        let Ok(slot) = slots.clone().acquire_owned().await else {
            break;
        };
        let mut bytes = first.bytes;
        let mut batches = vec![first.batch];
        let mut replies = vec![first.reply];
        while batches.len() < GROUP_REQUESTS {
            let Ok(next) = inbox.try_recv() else { break };
            if next.reply.is_closed() {
                continue;
            }
            if bytes + next.bytes > GROUP_BYTES {
                pending = Some(next);
                break;
            }
            bytes += next.bytes;
            batches.push(next.batch);
            replies.push(next.reply);
        }

        let single = batches.len() == 1;
        let command = if single {
            Command::PublishAwsV2(batches.pop().unwrap())
        } else {
            Command::PublishGroupAwsV2(batches)
        };
        // Submit in queue order. Each waiter still needs the committed apply
        // result, even though the next group can be submitted in the meantime.
        let Ok(result) = raft.client_write_ff(command).await else {
            continue;
        };
        writes.spawn(async move {
            let _slot = slot;
            let Ok(Ok(response)) = result.await else {
                return;
            };
            if single {
                let _ = replies.pop().unwrap().send(response.data.into_answer());
            } else if let Applied::Group(answers) = response.data
                && answers.len() == replies.len()
            {
                for (reply, answer) in replies.into_iter().zip(answers) {
                    let _ = reply.send(answer);
                }
            }
        });
    }
    while writes.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{EntryError, PublishEvent};
    use serde_json::{json, value::to_raw_value};

    #[test]
    fn group_size_bounds_encoded_data_and_errors() {
        let batch = PublishBatch {
            time: i64::MIN,
            entries: vec![
                Ok(PublishEvent {
                    bus: "a\u{0001}".repeat(100),
                    id: "abc".into(),
                    event: to_raw_value(&json!({"detail": ["\n", "猫", 42]})).unwrap(),
                }),
                Err(EntryError::new("Bad", "\u{0000}".repeat(510))),
            ],
        };
        let budget = group_bytes(&batch);
        assert!(
            serde_json::to_vec(&Command::PublishGroupAwsV2(vec![batch]))
                .unwrap()
                .len()
                <= budget
        );
    }
}
