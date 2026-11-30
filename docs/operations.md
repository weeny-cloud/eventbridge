# Operate Weeny EventBridge on Linux

Install the executable on a persistent Linux server, using the archive for its CPU architecture. For the invoice workflow with Weeny's app supervisor, see [the Weeny Cloud recipe](weeny-cloud.md).

```sh
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin weeny-eventbridge
sudo install -m 0755 weeny-eventbridge /usr/local/bin/weeny-eventbridge
sudo install -d -m 0750 -o root -g weeny-eventbridge /etc/weeny-eventbridge
sudo install -m 0640 -o root -g weeny-eventbridge config.json /etc/weeny-eventbridge/config.json
sudo install -m 0644 packaging/weeny-eventbridge.service /etc/systemd/system/weeny-eventbridge.service
sudo systemctl daemon-reload
sudo systemctl enable --now weeny-eventbridge
curl --fail http://127.0.0.1:8700/readyz
```

An inbound access key authenticates to the whole local account. Its `targets` list grants using those exact ARNs in `PutTargets`, including dead-letter queues. All keys can publish, read the ledger, and change local rules, so give keys only to trusted callers. A configured queue uses its separate outbound credentials, which should permit only `sqs:SendMessage` to that queue. Optional static outbound session tokens require rotation. Protect the config and SQLite files. Keep health and metrics on trusted networks and put a TLS reverse proxy in front of remote API callers. Preserve the signed host, headers, raw path and query. Outbound HTTPS validates certificates against public roots and an optional PEM `outbound_ca_file`.

## Three voters

Use three independently hosted Linux machines with reliable local disks and synchronized clocks. Install the same binary and config on every voter. Add a systemd override to bind the Raft listener to a private IP (`--node-id <positive-id> --cluster-listen <private-ip>:8701`). Set a 32-byte or longer token in the unit's private environment file as `WEENY_EVENTBRIDGE_CLUSTER_TOKEN`. Use a private or WireGuard network for replication and restrict the Raft listener to operators and peer nodes. HTTPS origins terminated by a trusted proxy are supported for replication.

Initialize once on one member with all three Raft origins.

```sh
curl -fsS -X POST http://events1.internal:8701/cluster/initialize \
  -H "Authorization: Bearer ${WEENY_EVENTBRIDGE_CLUSTER_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"1":"http://events1.internal:8701","2":"http://events2.internal:8701","3":"http://events3.internal:8701"}'
```

Route clients through a load balancer using active `GET /readyz` checks. Only a leader that can verify quorum is ready in cluster mode. `GET /healthz` is liveness. `GET /metrics` exports local event and delivery counts, leader state and oldest due work. Signed Rules operations against a follower or a minority return a retryable error. Clients should switch to a quorum-ready endpoint and handle ambiguous publish responses by deduplicating their business event.

## Acceptance and delivery ledger

For each successful `PutEvents` entry, the event and all targets matched at that point are committed together. Standalone acknowledges after the SQLite transaction commits. In cluster mode a majority persists the Raft log before the leader applies the transaction and replies. Followers can reconstruct the same matches by applying the committed event in catalog order. Both use SQLite WAL with `synchronous=FULL`. Storage must honor fsync. A successful response confirms acceptance even with zero targets. Targets may still be in flight. A timeout can leave an ambiguously accepted event. Re-publishing creates a new event ID.

Every matched rule and target gets a stable delivery ID, preserved through attempts and DLQ hand-off. A receiver should deduplicate by delivery ID. A successful SQS send means Queue accepted the message, while an HTTPS 2xx means the receiver acknowledged the POST. If the process dies between a destination's side effect and the ledger update, the successor retries after the 15-second attempt lease expires. The first attempt is recorded as `unknown`. The receiver may see a duplicate with the same ID.

The leader batches completed attempts and new leases in one Raft entry. A committed publish that creates delivery work wakes the dispatcher. The 50 ms poll also finds due retries and work inherited after a leadership change. A separate SQLite connection performs passive WAL checkpoints. Both connections use FULL synchronization and SQLite also checkpoints on the writer at 4,096 pages if needed.

The optimized binary reads earlier stores, snapshots and logs. Upgrading from the initial PR build requires a coordinated voter restart because dispatch and grouped publish entries use new wire formats. The grouped publish format also requires a coordinated restart when upgrading from the preceding build (`af3950b`). Upgrade all voters together before enabling archives, replay, or local bus targets. Backups from previous releases restore without these tables. A previous binary cannot resume archive or replay state. Take an application backup before upgrading and restart all voters on the new binary before resuming traffic. Keep the pre-upgrade backup as a separate recovery point. To retain later acknowledged events when rolling back to the preceding build, use the current binary’s backup and fresh restore procedure below.

The AWS pattern, replay, and numeric matching updates introduce new publish, forwarding and archive log entries. Stop all voters and take a backup before upgrading. Restart every voter on the new binary before resuming traffic. Older log entries retain their original matching and replay behaviour when reapplied. Restore the pre-upgrade backup on fresh storage when returning to an earlier binary after using new log entries.

New publishes receive time-ordered UUIDv7 event IDs. The timestamp in the ID records its generation time. The envelope's `time` field still follows the supplied event time. Earlier UUIDv4 IDs remain readable, including on retry and restore.

The current lease and the successful terminal receipt contain the fields the signed ledger needs for their corresponding attempts. SQLite stores separate history rows for prior tries, failures, uncertain sends and timestamp exceptions. The signed API, Raft snapshots and logical backups expose the complete history. Portable backups materialize the rows and can require more space than the compact application tables.

For a store that has written grouped publishes, pause traffic, back up the quorum-ready leader with the current binary, fence the old cluster, and use the fresh application-only restore procedure below on the rollback binary. An older voter cannot decode grouped entries in the Raft journal.

For a compact store that has **never written grouped entries**, to roll back to the preceding dispatch build (`d0dba87`), use the current binary's logical backup and the documented fresh restore. For an in-place downgrade, stop traffic and all voters, then run the following transaction against **each stopped voter database** before restarting the preceding binary. This transaction materializes inferred attempts and preserves the local Raft journal. It also works for a stopped standalone store. Earlier builds that predate the dispatch log command require the separate rollback procedure above.

```sh
sqlite3 /var/lib/weeny-eventbridge/eventbridge.sqlite \
  'PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; BEGIN IMMEDIATE; INSERT INTO attempts SELECT * FROM implicit_attempts; COMMIT;'
```

The age limit starts when the bus receives the event, independent of the published `Time` field. Defaults are 24 hours and 185 retries after the first attempt. Transient errors back off from about one second to about one minute plus jitter. Permanent rejection or exhausted retries route to the configured DLQ. DLQ delivery has its own 24-hour window and 12 attempts. If the DLQ also fails, `dead_letter_failed` remains visible. A single destination occupies at most half of the configured delivery concurrency. During downtime, accepted events remain queued and age continues to elapse. Expired work routes to its DLQ or records `expired`.

Changing, disabling, or removing a rule or target affects future publishes. The captured target definition and rendered input for pending work follow the original event and configuration at acceptance. The operator's URL and credential binding resolves by ARN at send time. Rotate credentials consistently on all nodes. Assign a new ARN when changing the logical destination. Removing a binding causes its pending sends to fail permanently. SQLite persists Raft snapshots in parts. Voters build and serve snapshots in bounded chunks directly from SQLite. A voter can reopen the saved snapshot metadata at startup without allocating a new copy. An incoming transfer uses one unlinked temporary file in the data directory while the receiving voter verifies and installs it. Leave room for that file plus the database and WAL. While a peer streams a saved snapshot, its read transaction can delay SQLite checkpoints, so budget WAL headroom for writes during a slow transfer. If a transfer is abandoned and no replacement snapshot arrives, restarting that follower releases its temporary file. Preserve quorum when restarting a voter. Use a filesystem with reliable locking and fsync.

## Bound ledger history

Set `--history-retention-days 30` on `serve`, or set `WEENY_EVENTBRIDGE_HISTORY_RETENTION_DAYS=30`. Set the same value on all voters. Enable it after all voters have been upgraded and a pre-retention backup has been taken. The default keeps the existing indefinite history policy. The first start with a configured policy builds the history indexes, so allow time and disk space for that work on existing stores.

The leader scans bounded batches and replicates eligible deletions. An event remains pinned by an archive reference, a pending delivery or a terminal delivery whose outcome is newer than the cutoff. Pruning removes the event, its delivery ledger and attempt rows together. The same worker clears expired finite-archive references in batches while preserving the capture window of active replays. Indefinitely retained archives continue to pin their events. Retention runs in the background and can lag while catching up or walking large archives. Expired history disappears from the signed inspection API and from new backups. SQLite can reuse the released pages for future writes. Existing backups retain their original recovery points.

Monitor free space on the data and backup volumes, the backlog and oldest due delivery metric, and readiness on each voter. Check the age of the most recent successful backup against your recovery objective. The history expiry policy controls retained data and is independent of the delivery retry window.

Once a cluster commits retention commands, disabling the policy stops future pruning. A previous binary cannot read the new entries in the Raft journal. To roll back while preserving the current durable state, back up with the current binary, fence the old voters and restore the application backup into fresh storage on the previous binary.

Sign the following read-only requests with service `events` and normal local credentials. See the recipe for a curl example.

- `GET /events/<event-id>` returns the saved event and accepted time.
- `GET /deliveries?event_id=<event-id>&limit=100` returns matched targets, attempts and outcomes, including the acknowledged destination message ID for SQS. Omit `event_id` for all deliveries. Pass the returned `before` cursor for the next page.

## Backup, restore and voter replacement

Back up the quorum-ready leader, or the standalone process. The command creates a consistent application-only SQLite copy, including pending events, attempts and ledger. Keep the config and credential material separately. Protect and checksum the backup.

```sh
umask 077
weeny-eventbridge backup --data-dir /var/lib/weeny-eventbridge --output eventbridge-backup.sqlite
sha256sum eventbridge-backup.sqlite > eventbridge-backup.sqlite.sha256
```

For standalone restore, fence the old process and restore to a fresh directory. For a new cluster, fence **every** old voter and its destination access, and verify and restore the **same** backup on all three fresh machines. Restart with matching account, region and bindings. Initialize the new cluster with a fresh token and verify known events and pending deliveries before reopening client traffic. Backup recovery can resend work accepted by a destination after the backup's recovery point.

```sh
sha256sum -c eventbridge-backup.sqlite.sha256
weeny-eventbridge restore --data-dir /var/lib/weeny-eventbridge-restored --input eventbridge-backup.sqlite
```

To replace one failed voter, fence that node and leave the majority online. Start a new member with an empty directory, matching configuration and a never-used positive node ID. On the current leader, submit the replacement. Raft adds a learner, waits for it to catch up, then commits the membership change.

```sh
curl -fsS -X POST http://events1.internal:8701/cluster/replace \
  -H "Authorization: Bearer ${WEENY_EVENTBRIDGE_CLUSTER_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"failed":3,"new_id":4,"address":"http://events4.internal:8701"}'
```

Inspect authenticated `GET /cluster/status` to verify three current voters and a ready leader before updating the load balancer. If a second voter is also lost, recover an original voter disk or restore the whole cluster from backup. [Proof and bench instructions](benchmarks.md)
