# EventBridge publish performance pass

The baseline is Weeny EventBridge `af3950b`. Measurements cover the candidate before the subsequent compatibility and recovery fixes. JetStream 2.15.3 ran with three file-backed replicas and `sync_interval: always`. The results below come from the same ARM64 Linux Docker Desktop VM with three voting processes, loopback networking and a host-backed persistent mount. The driver container had four CPUs. Each trial started fresh. The candidate’s public API continued to wait for durable quorum and leader application. The measured Linux binary and the fault-tested binary have SHA-256 `9fe7e08107f4705bcb6c11aee51aa1b8fe31c6001529d71412c3bc3154bbf00e`.

Across four 30,000-event bursts at 5,000 offered/s, the final candidate acknowledged 4,998 events/s and native JetStream acknowledged 4,999. Scheduled p99 fell from 215.3 ms on the previous Weeny build to 151.3 ms on the candidate. JetStream measured 35.1 ms. On external SQS and HTTPS fan-out the candidate drained 527 events/s, compared with 535 previously and 458 for JetStream with the pipelined adapter.

## Results

| Workload | Build | Trials | Events/s through drain | Call p99 ms | Scheduled p99 ms | Scheduled p99 range, ms | CPU s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Previous Weeny | 4 | 100.2 | 7.6 | 8.6 | 7.3–9.9 | 3.58 |
| steady | Candidate | 4 | 100.2 | 7.8 | 9.8 | 8.3–20.9 | 3.60 |
| steady | Native JetStream | 4 | 100.2 | 2.1 | 6.6 | 4.5–7.0 | 1.81 |
| mixed | Previous Weeny | 4 | 535.0 | 44.1 | 46.4 | 40.7–90.8 | 3.66 |
| mixed | Candidate | 4 | 526.6 | 46.0 | 47.2 | 40.6–57.1 | 3.64 |
| mixed | Native JetStream | 4 | 1,003.7 | 6.6 | 8.0 | 5.6–21.4 | 0.89 |
| mixed | JetStream + pipelined adapter | 4 | 458.0 | 20.3 | 23.0 | 16.6–103.2 | 9.02 |
| high | Previous Weeny | 4 | 4,410.8 | 82.5 | 222.3 | 202.2–664.8 | 1.46 |
| high | Candidate | 4 | 4,833.9 | 46.5 | 131.8 | 102.5–235.0 | 1.29 |
| high | Native JetStream | 4 | 4,999.9 | 17.9 | 18.2 | 5.8–38.9 | 1.17 |
| long | Previous Weeny | 4 | 4,996.2 | 43.9 | 215.3 | 138.8–337.9 | 7.22 |
| long | Candidate | 4 | 4,997.9 | 41.7 | 151.3 | 97.9–219.1 | 6.85 |
| long | Native JetStream | 4 | 4,999.0 | 27.0 | 35.1 | 26.2–47.2 | 6.35 |

Values are medians of four per-trial measurements. The range shows the smallest and largest scheduled-to-ack p99 observed. Call latency starts when the driver obtains a concurrency slot. Scheduled latency also counts a caller waiting for that slot. Rates include destination drain on the delivery workloads. An offered rate sets an upper bound on what this experiment can demonstrate. Host storage and scheduling produced substantial variation within a build. The offline log-replay test overlapped the start of the first six-trial short-burst block. We repeated the entire block in the same order after correctness checks and used that replacement for all three builds. A mixed-workload voter also failed to bind its listener before a timed trial started. The fixture now assigns distinct ports across all voters and reserves the receiver ports. A forced-duplicate test passed, and the failed startup was rerun.

- **Steady** offered 400 events at 100/s, one per signed request.
- **Mixed** offered 1,500 at 1,000/s in batches of ten. Of these, 1,350 matched both destinations.
- **High and long** offered 6,000 and 30,000 events respectively at 5,000/s, in batches of ten, with no destination matches. Both brokers used the same roughly 1 KiB event detail and the same limit of eight in-flight batches. For JetStream, a batch completes when all ten native publish acknowledgements arrive.
- The direct JetStream route used NATS subject filtering and two durable pull consumers. The external routes sent signed SQS requests and HTTPS requests to the same receivers with six in flight per destination. Weeny also committed its per-target delivery ledger as part of acceptance. Timing the direct and external routes separately exposes the cost of the additional work.

| Mixed workload | First destination p99 ms | Second destination p99 ms |
| --- | ---: | ---: |
| Previous Weeny | 1,119.6 | 1,443.0 |
| Candidate | 1,137.0 | 1,489.7 |
| JetStream + pipelined adapter | 771.8 | 1,778.3 |
| Native JetStream | 7.5 | 7.3 |

First and second destinations are SQS and HTTPS for the external routes, and the two NATS consumers for the native route.

## Longer low-rate and overload checks

With 2,000 events per trial at 100/s, both Weeny builds delivered all events. Median scheduled p99 was 21.7 ms on the preceding build and 43.5 ms on the candidate. The idle-path change improved all four pairs against always queueing. This final repeat still measured a low-rate tail regression against the original build.

Two repetitions per build offered 30,000 unmatched events at 10,000/s. They retained the same eight in-flight batches and durability settings.

| Workload | Build | Trials | Events/s through drain | Call p99 ms | Scheduled p99 ms | Scheduled p99 range, ms | CPU s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 offered/s | Previous Weeny | 2 | 4,267.9 | 106.1 | 4335.4 | 2811.8–5859.0 | 6.73 |
| 10,000 offered/s | Candidate | 2 | 5,812.9 | 65.0 | 2156.0 | 2141.6–2170.5 | 5.49 |
| 10,000 offered/s | Native JetStream | 2 | 7,131.9 | 27.5 | 1206.6 | 1090.6–1322.6 | 4.96 |

An experiment on the preceding candidate changed only the maximum number of Raft publish groups in flight from two to four. Both settings had four runs per workload.

| Workload | Build | Trials | Events/s through drain | Call p99 ms | Scheduled p99 ms | Scheduled p99 range, ms | CPU s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| high | Two groups | 4 | 4,907.1 | 47.2 | 132.1 | 124.2–152.6 | 1.25 |
| high | Four groups | 4 | 4,943.2 | 47.4 | 99.8 | 64.5–239.4 | 1.31 |
| long | Two groups | 4 | 4,995.9 | 43.3 | 123.5 | 74.4–247.1 | 7.14 |
| long | Four groups | 4 | 4,995.7 | 39.1 | 137.0 | 67.3–144.7 | 7.05 |

On the same preceding build, increasing the in-flight limit gave a smaller median short-burst tail and a larger median long-burst tail. The final build keeps two groups in flight.

We then bypassed the group queue for an isolated publish, using the same two Raft write slots. That change lowered scheduled p99 in all four paired 2,000-event slow runs. Mixed request sizes above the group byte limit continue along the existing large-request path.

| Workload | Build | Trials | Events/s through drain | Call p99 ms | Scheduled p99 ms | Scheduled p99 range, ms | CPU s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Always enqueue | 4 | 100.0 | 30.0 | 32.6 | 9.1–65.4 | 16.43 |
| steady | Direct when idle | 4 | 100.0 | 8.5 | 10.7 | 8.1–34.9 | 16.55 |
| high | Always enqueue | 4 | 4,982.6 | 42.0 | 74.4 | 49.0–274.8 | 1.31 |
| high | Direct when idle | 4 | 4,982.3 | 40.4 | 84.7 | 67.3–94.1 | 1.27 |

The tables summarize 66 trials. Each trial reconciled all expected IDs with zero missing, duplicate or unexpected arrivals. The four adapter trials were collected earlier in the same session with the same binary, destinations and driver. The per-event traces for this pass are retained separately.

## Changes and attribution

The publisher admits up to 64 queued requests, groups at most 16 requests or 256 KiB, and allows two groups to await application. An isolated request submits directly to Raft and shares the two available slots with queued groups. Larger requests use the existing single-command path. Each grouped request keeps its acceptance time, ordered successes and partial errors. Grouping leaves the Raft majority and SQLite FULL synchronization requirements in place. In one 6,000-event storage-candidate trial, 600 SDK requests produced 227 Raft publish commands, compared with 600 on the preceding build.

The service retains the encoded event envelope through the Raft and SQLite paths, reads the Raft journal on a separate WAL connection, limits replication by encoded bytes, enables TCP_NODELAY on accepted sockets, and wakes the dispatcher when a publish creates delivery work. A dedicated writer can flush a committed apply and a later append together. It releases both responses after commit and rolls both operations back on error. The dispatcher receives typed work and grouped publish responses travel directly to local waiters.

JetStream’s fast proposal path guards queued entry count and bytes. Its file store writes buffered data to a message block and synchronizes the file in sync-always mode. These were specific comparisons for bounded proposals and shared flushes. The pinned OpenRaft core awaits its durable log callback before advancing its append command, even when storage offers an asynchronous append interface. [JetStream Raft proposals](https://github.com/nats-io/nats-server/blob/v2.15.3/server/raft.go) · [JetStream file store](https://github.com/nats-io/nats-server/blob/v2.15.3/server/filestore.go) · [OpenRaft 0.9.26 core source](https://docs.rs/crate/openraft/0.9.26/source/src/core/raft_core.rs)

In a separate four-pair comparison, carrying typed results raised mixed throughput from 520 to 538 events/s and lowered CPU from 3.81 to 3.51 seconds. Mixed scheduled p99 rose from 38.8 to 49.7 ms. In the long publish test, scheduled p99 fell from 231.6 to 127.7 ms while throughput stayed within 0.2%. The measurements support keeping the change for lower delivery CPU and show why throughput alone is insufficient.

A diagnostic binary that acknowledged unmatched SDK requests immediately after authentication and parsing measured about 4.9 ms scheduled p99 at 5,000/s. It performed no durable write. This measures the SDK, HTTP, signing and parser path under this workload. It cannot serve as a broker result.

A separate instrumented 30,000-event run on the preceding build sampled elapsed time inside the leader. Each stage emitted complete blocks of 128 samples. The table contains the observed sample count and latencies. Transaction stages overlap with the group submission measurement and cannot be added together.

| Leader stage | Samples | p50 ms | p99 ms |
| --- | ---: | ---: | ---: |
| Queued at publisher | 2,944 | 1.60 | 20.12 |
| Group submission through apply reply | 1,408 | 6.41 | 30.34 |
| Append transaction including commit | 1,408 | 0.87 | 9.27 |
| Apply transaction including commit | 1,408 | 1.45 | 11.26 |
| SQLite commit call across transaction types | 2,944 | 1.13 | 3.64 |

This run measured 41.5 ms call p99 and 180.0 ms scheduled p99 end to end. It implicates both Raft and waiting to issue work under the eight-batch client limit. The leader emitted fewer than 128 combined transactions, so the probe produced no complete sample block for that stage. The separate timing binary is excluded from the comparative tables.

## Verification and reproduction

The default Rust suite passed 12 tests, including OpenRaft storage conformance, shared-transaction rollback on a forced SQL failure, partial response ordering and byte-bounded replication of oversized entries. The separate captured-log replay reproduced identical logical table digests. Formatting and Clippy with warnings denied passed.

The signed SDK recovery suite exercised Rules, fan-out, loss after a destination accepted a send, dead-letter routing, failed voter replacement, minority refusal and application restore. A separate test started all voters on the preceding binary, upgraded their existing stores, submitted mixed-success and oversized batches, and killed the leader during a concurrent burst. The journal contained 11 grouped entries. All 98 acknowledged IDs retained their original entry positions on the successor and after a fresh restore on the older binary. The 73 interrupted requests had ambiguous outcomes.

On a Linux host, build the release candidate and prepare a fresh `RUNNER_TEMP` directory with the pinned Queue binary at `queue/target/release/weeny-queue` and the Python environment at `eventbridge-venv/`. Set `ARCH` to `arm64` or `amd64` and `GITHUB_SHA` to the candidate revision. The repository’s Linux workflow shows the Queue revision and environment setup. Each trial uses an isolated test directory. [Linux setup](../../.github/workflows/linux.yml) · [Benchmark instructions](../../docs/benchmarks.md)

```sh
bash bench/native.sh --publish
python tests/publish_recovery.py --binary /path/to/candidate --previous /path/to/af3950b
python tests/recovery.py --binary /path/to/candidate --queue-binary /path/to/weeny-queue
```

This pass covers one ARM64 host and synthetic workloads. A native AMD64 repeat, independent voter hosts, and sustained production-like traffic are outstanding. Voters must be upgraded together before grouped entries are written. Use a fresh application backup restore for a rollback. [Operations](../../docs/operations.md)
