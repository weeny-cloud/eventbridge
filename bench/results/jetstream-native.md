# JetStream with and without the delivery adapter

The earlier end-to-end benchmark routed JetStream messages to signed SQS and a durable HTTPS receiver through two Python consumers. It measured the whole route. This comparison runs the current Weeny binary and JetStream 2.15.3 on the same native Linux runners and measures what changes when JetStream uses a different delivery schedule or sends directly to durable NATS consumers. [Earlier comparison and traces](performance-pass.md) · [Weeny ledger benchmark](ledger-write-pass.md)

At 100 events/s with both destinations active, the earlier JetStream comparison had lower median publish p99 on ARM64 (2.81 vs 7.29 ms) and AMD64 (4.32 vs 9.15 ms). On the host-backed disk, JetStream also reached SQS in 0.40–0.41 s p99 compared with Weeny's 1.95–1.96 s. Those trials used the earlier Weeny build and the original adapter. [Earlier native traces](performance-pass-native.json.gz) · [Host-backed measurements](performance-pass.md#arm64-docker-desktop-with-a-host-backed-disk)

## Final Linux results

All 64 trials on the final harness completed, accepting 168,000 events. Each of SQS and HTTPS observed all 32,400 expected deliveries once across the three external delivery modes. Each native consumer observed all 10,800 expected events once. [Final Ubuntu ARM64 and AMD64 run](https://github.com/weeny-cloud/eventbridge/actions/runs/46394317501) · [Raw traces and environment](jetstream-native.json.gz)

### Mixed burst at 1,000 events/s

The destination columns report SQS and HTTPS on the external routes, and the two durable consumer observations for the direct NATS route. The native route hit the offered rate. The burst establishes that pace on the tested runners and leaves its maximum sustained rate open.

| Runner | Mode | Events/s through drain | Publish p99 ms | First destination p99 ms | Second destination p99 ms | CPU seconds | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ARM64 | Weeny | 471 | 23.48 | 514.42 | 1,686.94 | 5.07 | 54.23 |
| ARM64 | JetStream + original adapter | 205 | 16.27 | 2,805.47 | 5,784.60 | 11.98 | 156.41 |
| ARM64 | JetStream + pipelined adapter | 218 | 21.96 | 3,498.49 | 5,346.78 | 14.37 | 164.88 |
| ARM64 | Native JetStream | 1,003 | 6.33 | 9.98 | 8.89 | 1.69 | 95.16 |
| AMD64 | Weeny | 652 | 37.69 | 66.72 | 1,008.76 | 3.61 | 61.47 |
| AMD64 | JetStream + original adapter | 330 | 9.69 | 1,278.61 | 3,043.04 | 7.34 | 166.24 |
| AMD64 | JetStream + pipelined adapter | 351 | 15.92 | 1,632.29 | 2,770.54 | 8.43 | 173.58 |
| AMD64 | Native JetStream | 1,005 | 5.53 | 9.74 | 10.85 | 0.83 | 96.39 |

The pipelined adapter drained around 6.5% more events per second on both architectures. Median HTTPS p99 fell by 8–9%, while SQS p99 rose 25–28% and CPU use rose 15–20%. Weeny drained about twice as fast as JetStream with the original adapter on the same SQS and HTTPS workload. Both JetStream adapter schedules had lower median burst publish p99 than Weeny on the final runners. Native and adapted JetStream acknowledge a stored stream event. Weeny also commits the matched delivery records before returning its acknowledgement.

### Publish without destination work

| Runner | Offered | Mode | Acknowledged events/s | Call-to-ack p99 ms | Scheduled-to-ack p99 ms |
| --- | ---: | --- | ---: | ---: | ---: |
| ARM64 | 1,000/s | Weeny | 1,003 | 10.27 | 10.84 |
| ARM64 | 1,000/s | Native JetStream | 1,004 | 4.48 | 5.42 |
| ARM64 | 5,000/s | Weeny | 4,953 | 47.39 | 88.79 |
| ARM64 | 5,000/s | Native JetStream | 4,996 | 9.55 | 10.18 |
| AMD64 | 1,000/s | Weeny | 1,005 | 8.54 | 9.12 |
| AMD64 | 1,000/s | Native JetStream | 1,004 | 3.63 | 4.50 |
| AMD64 | 5,000/s | Weeny | 4,686 | 102.59 | 111.82 |
| AMD64 | 5,000/s | Native JetStream | 5,001 | 8.64 | 9.32 |

At 5,000 offered events/s, native JetStream held the offered rate at roughly 9–10 ms scheduled-to-ack p99. Weeny measured 89 ms on ARM64 and 112 ms on AMD64. Native JetStream used 0.71–1.32 CPU seconds at that rate, compared with 1.32–1.58 for Weeny. It peaked at 141–144 MiB RSS, compared with 50–56 MiB for Weeny. The first run showed the same latency ordering at 5,000/s with markedly different gaps, especially on AMD64.

## Repeated runs

The first Linux matrix finished all 64 trials, accepting 168,000 events. Direct JetStream sustained the offered 1,000 events/s with two NATS consumers, whose arrival p99 was 4.7–8.0 ms across the two runners. At 5,000/s with no consumers, JetStream had 5.75 ms scheduled-to-ack p99 on ARM64 and 3.47 ms on AMD64. Weeny measured 95.02 and 9.56 ms. Both processed approximately the offered rate, with more queueing on Weeny ARM64. The effect at 1,000/s was mixed. [First complete Linux run and artifacts](https://github.com/weeny-cloud/eventbridge/actions/runs/46392535381)

A second matrix tightened the test CA's certificate extensions. Both architectures completed all mixed trials and reproduced the throughput ordering. Pipelined adapter throughput rose by 12% on ARM64 and 6% on AMD64. An AMD64 JetStream process failed to listen during a subsequent publish-only trial, and the CI matrix canceled the remaining ARM64 work. This harness picked the nodes' ports independently, leaving a possible duplicate allocation. The runner now assigns distinct client and route ports across the fixture and prints the process log when a listener fails. The local regression check fed it repeat allocations and verified all six JetStream ports were distinct. [Partial repeat and startup failure](https://github.com/weeny-cloud/eventbridge/actions/runs/46392884462)

## Workloads

Each runner uses local storage and three voting processes per trial. JetStream uses file storage with `sync_interval: always`, three stream replicas and three replicas per durable consumer. Weeny runs its normal signed API and waits for durable quorum and leader application. The payload is about 1 KiB and the driver uses ten-entry groups with at most eight groups in flight. Weeny accepts a group in one signed `PutEvents` request. JetStream uses ten individual concurrent acknowledged publishes and times the group through its last acknowledgement.

- **Native JetStream** publishes to paid or unmatched subjects and uses two durables with a paid-subject filter. The application encodes the paid predicate in the subject before publication. Each consumer pulls up to 64 messages through the NATS API and uses confirmed acknowledgements. There is no SQS, HTTPS, JSON predicate evaluation inside a delivery adapter, or external receiver fsync on this route.
- **JetStream with the original adapter** uses two durable pull consumers over one subject and evaluates the nested predicate in Python. Each consumer fetches six messages and waits for all of their sends and confirmed acknowledgements before fetching again.
- **JetStream with pipelined delivery** retains the predicate, destinations, acknowledgement policy, and cap of six concurrent sends per destination. Each slot has its own pull subscription bound to the same durable consumer and requests a single new message as soon as the slot is free. This changes pull granularity as well as scheduling.
- **Weeny** uses its own nested rule evaluation and sends to the same signed SQS journal and HTTPS receiver, using the same per-destination concurrency cap as each JetStream adapter.

The mixed burst offers 1,500 events at 1,000/s with 1,350 matches for each of two destinations. The publish-only trials offer 1,500 at 1,000/s and 6,000 at 5,000/s. All publish-only events are unmatched for Weeny. JetStream has a replicated stream and no consumers in those trials. Each combination runs four times on each architecture in counterbalanced order. The reported p99 is the median of four trial p99s. Scheduled-to-ack adds client-side queue time before a group gets an in-flight slot. Throughput runs from the start through the last publish acknowledgement or last matching arrival. The driver verifies that each JetStream durable settles and that all expected IDs reach each destination once. The last confirmed consumer acknowledgement may arrive after the last measured observation. CPU and memory cover broker-side processes, including the adapters and Queue where present. The common publisher, observation client and external HTTPS receiver sit outside process totals.

Native consumer arrival measures receipt by a NATS client. The two external paths measure SQS observation and HTTPS arrival while requiring signed SQS and successful HTTPS requests. The native setup also changes subject filtering and pull size. The original-versus-pipelined pair keeps the external work in place and estimates the effect of that particular delivery scheduling change. Both external routes use the same receiver and the same Queue binary.

Run the matrix with `bash bench/native.sh --jetstream` in the Linux workflow. The `native-jetstream` PR label enables it on subsequent branch pushes. [Benchmark runner](../native.sh) · [NATS stream and consumer behavior](https://docs.nats.io/concepts/jetstream)


## Validation

Every reported benchmark trial used disposable loopback services. A local five-mode smoke test exercised both direct JetStream modes, both adapter schedules, and Weeny. A separate local leader-kill smoke test settled both external delivery routes. Weeny replayed six SQS sends with their original delivery IDs. JetStream had no repeat receipts in that single crash. These fault trials are outside the latency and throughput summary.

## Why test group commit at publish ingress

Each signed `PutEvents` becomes one `raft.client_write`. In pinned OpenRaft 0.9.26 the leader wraps that client command in a one-element vector. Its core waits for the append callback before continuing. Weeny's storage adapter commits one FULL-synchronous SQLite transaction per append call. The later state-machine apply can already group committed entries into one SQLite transaction. JetStream 2.15.3 drains queued leader proposals, flushing at 256 KiB or 4,096 entries and sending the remaining entries immediately. [Weeny submission](../../src/cluster.rs) · [Weeny log append and apply](../../src/raft_storage.rs) · [OpenRaft core source](https://docs.rs/openraft/0.9.26/src/openraft/core/raft_core.rs.html) · [JetStream leader loop](https://github.com/nats-io/nats-server/blob/2a9066eb57ff4aa50d8e6a979bdfbd6a8b9db251/server/raft.go#L3723-L3810)

An instrumented local experiment used three voter processes on one macOS ARM64 host. Each trial offered 600 ten-event signed requests at 5,000 events/s, with eight concurrent requests, about 1 KiB per event, one active rule and zero matching events. The driver checked that all 6,000 returned IDs were distinct, the leader stored 6,000 events and the delivery ledger was empty. Both versions recorded entry counts and timings around each SQLite append and apply commit. The prototype combined up to eight already queued publish requests into one Raft command and applied each request with its original event IDs and timestamp in a single transaction. Each caller received its own result after commit. The worker waited for the current group to finish and imposed no timer to fill the next group.

| Run order | Build | Elapsed seconds | Call-to-ack p99 ms | Leader log commits | Leader apply commits |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Current | 7.72 | 154.0 | 600 | 233 |
| 2 | Grouped | 4.28 | 101.1 | 150 | 150 |
| 3 | Grouped | 4.22 | 97.1 | 150 | 150 |
| 4 | Current | 8.11 | 165.8 | 600 | 256 |
| 5 | Current | 9.39 | 201.6 | 600 | 242 |
| 6 | Grouped | 5.59 | 283.6 | 150 | 150 |

In the baseline, median leader append work before commit took 62–67 μs per trial. Median commit time was 7.6–8.1 ms. Grouping cut leader append commits by 75% and raised median accepted throughput from 739 to 1,402 events/s. The grouped p99 ranged from 97 to 284 ms, including the worst trial. The machine saturated well below the offered rate for both builds, and compilation overlapped part of the experiment. Absolute timings and the size of the speedup need independent native Linux validation. Direct comparison with the Linux JetStream numbers would mix hosts and filesystems.

Four mixed runs on the same Mac offered 1,500 events at 1,000/s, with 1,350 matches routed to both SQS and HTTPS. Current, grouped, grouped and current builds drained 83.3, 74.3, 84.7 and 79.0 events/s respectively. Their publish p99s were 149, 478, 147 and 156 ms. All four reconciled all 1,350 IDs once at each destination. The single in-flight group introduced head-of-line waiting behind quorum and apply. The mixed runs showed no consistent gain. The next candidate to test is bounded pipelining of groups so the leader can form and submit a second group while the first awaits quorum. Compare it against current on both native Linux workloads and include low-rate single requests to expose batching delay.

A production candidate needs a bound on serialized bytes as well as request count, backpressure on queued bytes, and an upgrade strategy for the grouped log command. The replication transport accepts at most 28 MiB per request and currently permits up to three entries per RPC. Test mixed-size traffic, overlapping catalog mutations, partial batch errors, minority refusal and a leader change with queued writes before enabling grouping. Preserve each caller's timeout budget, commit ordering, and result mapping. The prototype ran only in a disposable checkout.

Two smaller opportunities remain. A successful all-unmatched publish wakes the dispatcher, which then queries for work through the same SQLite connection mutex used by replication. Carrying an internal “created deliveries” flag from committed apply could avoid that query while retaining the retry timer. A separate measurement should count log entries reread and decoded for replication and state-machine apply under the same mutex. Those counts can establish whether a separate WAL reader or a bounded recent-entry cache pays for its invalidation and recovery complexity. [Publish notification](../../src/cluster.rs) · [Dispatcher](../../src/delivery.rs) · [Work query](../../src/store.rs)
