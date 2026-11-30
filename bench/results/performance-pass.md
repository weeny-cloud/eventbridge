# EventBridge performance pass

The comparison uses JetStream 2.15.3, three file-backed replicas with `sync_interval: always`, two durable consumers, a real SQS journal and a TLS receiver that fsyncs every accepted event. The matched profiles send 90% of accepted events to both destinations. CPU and RSS include Queue and the JetStream delivery adapter. Publisher acknowledgement and destination arrival are measured separately. Each cluster runs on one Linux host. [Driver and original test method](../../docs/benchmarks.md)

## Native Ubuntu results

Two four-CPU Ubuntu 24.04 runners, one ARM64 and one AMD64, each ran the previous build, candidate and pinned JetStream on local ext4 storage. Each workload ran twice per implementation with reversed ordering. All 36 trials settled. Across them, 40,800 events were acknowledged and all 20,520 matches arrived once at each destination. [CI run and Linux artifacts](https://github.com/weeny-cloud/eventbridge/actions/runs/46315615794) · [Raw native traces, filesystem details and binary digests](performance-pass-native.json.gz)

| Runner and broker | Burst events/s through drain | p99 publish ack | p99 SQS arrival | p99 HTTPS arrival | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| ARM64 previous Weeny | 228–236 | 27–29 ms | 4.80–4.98 s | 4.86–5.07 s | 64 MiB |
| ARM64 optimized Weeny | 458–463 | 33–37 ms | 0.47–0.50 s | 1.74–1.78 s | 54–55 MiB |
| ARM64 JetStream + adapter | 198–205 | 19–107 ms | 2.63–2.85 s | 5.80–6.04 s | 154–157 MiB |
| AMD64 previous Weeny | 187–200 | 32–35 ms | 5.98–6.44 s | 6.01–6.50 s | 70–71 MiB |
| AMD64 optimized Weeny | 426–429 | 44–55 ms | 0.62–0.66 s | 2.00–2.02 s | 60–61 MiB |
| AMD64 JetStream + adapter | 201–205 | 17–202 ms | 2.85–3.06 s | 5.78–5.93 s | 163–164 MiB |

The optimized native bursts used 5.5–5.7 aggregate CPU seconds, down from 12.6–15.9. JetStream with the adapter used 11.7–12.4. Weeny's burst publish p99 **increased on both architectures** while its destination latency fell. With all events unmatched at 1,000/s, Weeny publish p99 fell from 20–22 ms to 6.1–8.8 ms on ARM64 and 6.4–7.2 ms on AMD64. JetStream measured 4.4–5.7 and 5.2–7.3 ms respectively. At 100/s with fan-out, all builds met the offered rate, and optimized Weeny's p99 HTTPS arrival was 12–15 ms across runners. Its steady-load CPU use increased versus the earlier Weeny build.

The burst comparison covers the full signed SQS and TLS delivery path. The JetStream adapter uses Python workers and waits for every send and acknowledgement in a fetch before fetching the next group. Its cost and the receiver's TLS behavior are part of the result. The publish-only workload and the connection-reuse experiment below show why the end-to-end ranking cannot establish a general broker speed advantage.

## What changed

JetStream drains queued Raft proposals in batches bounded by both bytes and entry count. Its consumer forwarder also combines pending consumer state updates, and a nonblocking signal wakes a consumer that has work. The file store writes buffered bytes and calls sync in the configured always-sync mode. The benchmark adapter gives SQS and HTTPS their own durable consumers and acknowledges after a successful destination reply. [Raft leader loop](https://github.com/nats-io/nats-server/blob/2a9066eb57ff4aa50d8e6a979bdfbd6a8b9db251/server/raft.go#L3723-L3810) · [Consumer proposal batching](https://github.com/nats-io/nats-server/blob/2a9066eb57ff4aa50d8e6a979bdfbd6a8b9db251/server/consumer.go#L3087-L3172) · [Consumer wakeup](https://github.com/nats-io/nats-server/blob/2a9066eb57ff4aa50d8e6a979bdfbd6a8b9db251/server/consumer.go#L3786-L3793) · [File-store flush](https://github.com/nats-io/nats-server/blob/2a9066eb57ff4aa50d8e6a979bdfbd6a8b9db251/server/filestore.go#L8850-L8930) · [Adapter](../jetstream_adapter.py)

Weeny previously committed each destination receipt separately and ranked every ready delivery before taking a few leases. In two fresh 1,500-event trials the leader recorded 2,700 receipt commands plus 591–598 claim commands. The new dispatcher records collected receipts and grants replacement leases in one command. It used 471–505 dispatch commands for the same 2,700 receipts in the first two optimized trials. A successful publish wakes the dispatcher, and its timer handles retries and leadership changes. The same attempt-number fence, lease-before-send boundary and cap of six per destination applied throughout these comparisons.

Each claim now seeks to the oldest eligible work for each pending ARN, reads bounded indexed ranges and interleaves them in the original order. With two equally deep destinations and 12 slots, a selection microbenchmark on local SQLite 3.45.3 took 1.10 ms for 1,000 pending rows and 54.55 ms for 50,000 using the old selection. The new candidate selection took 0.012 and 0.013 ms respectively. The benchmark checked identical ordered IDs and measured selection only, excluding row hydration and writes. Cost still depends on the number of distinct pending destinations.

A publish batch now parses each active rule once per bus and reads its targets once if any entry matches. A successful receipt updates the delivery and attempt directly, with the attempt number and lease checked inside the transaction. A separate connection performs passive WAL checkpoints with FULL synchronization. The writer retains its automatic checkpoint fallback. Each accepted publish still waits for durable quorum and leader application.

## ARM64 Docker Desktop with a host-backed disk

Fresh trials used the original four-CPU, two-GiB limit, persistent host-backed mount and fixed cohort. Groups of ten offered 1,500 events at 1,000/s, including 1,350 matches. The following ranges use the first two trials per implementation. A third optimized burst during a later index comparison measured 379/s, 91 ms p99 publish and 2.25 s p99 SQS. Each settled with every expected destination arrival, zero unexpected IDs and zero duplicates. Short runs expose real timing variation, especially in the publish tail.

| Burst on host-backed storage | Events/s through drain | p99 publish ack | p99 SQS | p99 HTTPS | CPU seconds | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous Weeny | 251–260 | 74–146 ms | 4.26–4.45 s | 4.26–4.45 s | 8.96–9.32 | 56.1–56.3 MiB |
| Optimized Weeny | 414–427 | 64–96 ms | 1.95–1.96 s | 2.02–2.14 s | 4.00–4.30 | 46.7–47.5 MiB |
| JetStream + adapter | 412–415 | 6.5–27.6 ms | 0.40–0.41 s | 2.11–2.14 s | 6.80–6.93 | 180–186 MiB |

At 100/s all three sustained the offered rate. Optimized Weeny's p99 SQS arrival was 9.8–22.3 ms and HTTPS was 11.6–23.4 ms. The earlier binary measured 63 ms for both in its fresh steady trial. Waking immediately incurred a low-load CPU tradeoff. Weeny used 0.94–0.95 average cores versus 0.65 previously and 0.77–0.81 for JetStream. In a separate 6,000-event burst, optimized Weeny drained 405/s and JetStream 410/s. P99 SQS was 8.55 s and 1.70 s respectively. All 5,400 matches reached each destination.

The HTTPS fixture materially affects the ceiling. Allowing HTTP/1.1 connection reuse and a 128-connection listener backlog, with six senders per destination, produced 446/s for Weeny and 615/s for JetStream in one trial each. With fresh TLS connections, a backlog of 128 and sixteen senders per destination, Weeny drained 537/s and JetStream 425/s. At sixteen senders with the original small listener backlog, the JetStream adapter observed only 534 and 535 of 1,350 HTTPS receipts within the 40-second drain window. All expected SQS receipts arrived. Those two timeouts are included in the raw traces and excluded from settled throughput comparisons.

## Where the remaining time goes

In two uninstrumented, publish-only trials Weeny's p99 was 8.1–9.2 ms and JetStream's was 4.0–4.7 ms. One earlier baseline measured 57 ms. A later optimized publish-only repeat reached 116 ms p99, so the early 8–9 ms range is not a dependable latency bound on this host. Unmatched entries still exercise authentication, durable publication and rule evaluation. They remove the destination writes that compete with publishing.

A separate diagnostic build timestamped 150 publish batches at Raft submission, log append, state-machine application and reply on the leader. With fan-out, SQL inside application measured 0.30 ms median and 0.83 ms p99. Committing that transaction measured 11.6 ms median and 63.6 ms p99. Between finishing local log append and enqueueing application, the median was 18.0 ms and p99 was 46.0 ms. This interval includes replication and scheduling. Without fan-out, median application commit fell to 1.93 ms. These are overlapping sources of contention at the workload level. Stage percentiles must not be added. The instrumented run is excluded from throughput ranges.

The ledger shows the SQS gap starts before the send. In the 1,500-event optimized burst, p99 from event acceptance to the first recorded SQS lease was 1.95 s, while lease to observed completion took 40–51 ms. JetStream's SQS consumer can progress independently of the HTTPS consumer's replicated state. The next design to benchmark is a destination-specific durable dispatch cursor or lease range that can advance independently, with the same crash-boundary and duplicate-accounting tests. Further publish work should measure dirty pages and application commit time on the target filesystem.

Opening a second SQLite database for the Raft log reduced publish-only p99 in a fresh fixture but raised mixed-load p99 to 110 ms at 400/s. Two concurrent dispatch loops with the same aggregate send limits reached 344–352/s. A single compound index in place of three mutable delivery indexes gave 444–463/s in its first two bursts, then 355/s against 379/s for the candidate in the final pair. The 6,000-event throughput was essentially identical and its publish tail worsened. The PR retains the original database layout, the added destination index and one dispatch loop. These experiments used fresh disposable stores.

## Recovery and reproduction

The optimized build passed the SDK contract, ordered partial batch behavior, FIFO, retry and DLQ checks, voter replacement, minority refusal and backup restore. Killing the sender after the HTTPS receiver fsynced and before the reply reproduced exactly two physical accepts with one stable delivery ID and ledger outcomes of unknown then accepted. In a separate upgrade test, two voters opened prior-version state and a third replayed the earlier log. Sorted event, delivery and attempt table digests matched on all three before a new publish reached both destinations. One preliminary replay observation timed out, and a fresh run with Raft status and final table checks passed.

The optional native comparison runs on pull request updates carrying the `benchmark` label. It builds the pre-optimization revision alongside the candidate, verifies the pinned NATS release archive, reverses the order of the three builds, and requires every healthy trial to settle with complete, duplicate-free destinations. [Native runner](../native.sh) · [Raw host-backed trials and stage timings](performance-pass-linuxkit.json.gz)
