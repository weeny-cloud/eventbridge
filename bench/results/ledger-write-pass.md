# Reducing durable ledger writes

Two native Linux runners compared the compact ledger with the preceding optimized implementation, `e75fc1f`. Each runner used three voting processes, a signed SQS journal and a TLS receiver with a durable receipt. Publish acknowledgement still waits for durable Raft quorum and leader application. [Earlier performance pass](performance-pass.md)

## Native results

The final build (`1829ba2`) reduced median burst publish p99 by 10% on ARM64 and 12% on AMD64. The baseline and candidate ran on the same runner for each architecture. Each cell below shows the preceding build followed by the compact build. [Final Linux run](https://github.com/weeny-cloud/eventbridge/actions/runs/46389968982) · [Raw traces and environment for both experiments](ledger-write-pass.json.gz)

| 1,500-event mixed burst | Publish ack p99 | End-to-end events/s including drain | To SQS p99 | To HTTPS p99 | Aggregate CPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| ARM64 | 29.46 → 26.43 ms | 495.4 → 507.5 | 438 → 276 ms | 1,533 → 1,461 ms | 5.06 → 4.95 |
| AMD64 | 14.83 → 13.04 ms | 617.9 → 622.3 | 25 → 21 ms | 1,064 → 1,059 ms | 4.74 → 4.62 |

Across the 32 final live trials, both builds together accepted 39,200 events. Each destination observed all 24,480 matched events once. There were zero failed publish entries or unexpected arrivals. Trial variation matters. ARM64 burst publish p99 ranged from 26.4–33.0 ms before and 21.4–32.1 ms after. AMD64 ranged from 13.8–16.2 ms before and 11.7–14.2 ms after.

At 100 events/s with fan-out, both builds kept pace. Publish p99 increased from 5.70 to 6.19 ms on ARM64 and from 2.86 to 2.94 ms on AMD64. With all events unmatched at 1,000/s, ARM64 moved from 6.10 to 6.30 ms and AMD64 from 4.33 to 4.23 ms. The repeatable storage gain was on dispatch, where publishes compete with durable fan-out for the same writer.

| Captured burst log | Publish WAL frames, preceding → compact | Dispatch WAL frames, preceding → compact |
| --- | ---: | ---: |
| ARM64, preceding build | 9,202 → 8,663 (−5.9%) | 15,370 → 7,928 (−48.4%) |
| ARM64, compact build | 7,097 → 6,531 (−8.0%) | 15,864 → 8,247 (−48.0%) |
| AMD64, preceding build | 8,781 → 8,342 (−5.0%) | 16,736 → 8,850 (−47.1%) |
| AMD64, compact build | 6,649 → 6,220 (−6.5%) | 16,827 → 8,891 (−47.2%) |

Each row uses identical IDs, commands and transaction boundaries for both implementations. Each log has 150 publish commands and 2,700 delivered target sends. Comparing across rows also changes ID order and dispatch interleaving. The first implementation compacted only active attempts and reduced dispatch frames by 17–19% in its own same-log replays. The final implementation also reconstructs a successful attempt from the receipt. [First Linux run](https://github.com/weeny-cloud/eventbridge/actions/runs/46388561106)

## Implementation

- A durable lease supplies the start, number and phase of an open attempt. Successful delivery supplies its terminal outcome, receipt and finish time. The ledger reconstructs these attempt rows when read. It persists prior tries, failures and lost-lease outcomes explicitly. It also persists the exact attempt time if a backward clock step would make it ambiguous. A stale completion still has to match the active attempt number.
- New event IDs use UUIDv7 so the event and event-to-delivery indexes insert nearby keys. Delivery IDs retain the existing hash algorithm. Replaying an old log preserves its original event and delivery IDs. AWS documents the event ID as a UUID. [AWS event metadata](https://docs.aws.amazon.com/eventbridge/latest/ref/events-structure.html)
- The metrics query gets the oldest pending time in the same scan it uses for delivery counts. Removing its separate index saves a write when work is inserted, leased and finished.

## Measurement

The burst offers 1,500 events at 1,000/s in ten-entry signed requests. Of those, 1,350 match both destinations. Each build runs four bursts per architecture with alternating order, two steady trials at 100/s, and two publish-only trials at 1,000/s. The reported burst medians are medians of the four per-trial statistics. Throughput includes the drain to both destinations. The traces retain individual publish acknowledgements, delivery observations, CPU use and memory. The runners are shared infrastructure and the four repeats do not establish a production latency bound.

The offline test reads each build's captured Raft log into each storage implementation on the same runner. Both replays use one command per FULL-synchronous transaction with automatic checkpointing disabled to count every appended 4 KiB WAL frame. No live benchmark changes its checkpoint policy. The profiler verifies matching logical contents for buses, rules, targets, events, deliveries and attempts against the captured voter. Frame counts measure SQLite application writes, excluding Raft log appends, filesystem metadata and subsequent checkpoint I/O. [Replay driver](../ledger_pages.rs) · [Paired workloads](../native.sh)

## Recovery and compatibility

The tests cover stale and repeated receipts, loss of leadership after a receiver saves a send, DLQ delivery, retention of original attempt times, voter replacement, loss of quorum and restore. An additional local test stopped the preceding binary during an active HTTPS send, restarted the compact binary on the same database, then restored a compact backup with the preceding binary. Both interrupted sends yielded two physical receipts, one stable delivery ID and the attempt sequence `unknown`, `accepted`. Portable backups and Raft snapshots contain conventional history rows for earlier readers. A separate in-place downgrade exercised the documented SQL on a stopped store. The preceding binary recovered the held send and retained both attempt sequences with their original IDs. [Operations procedure](../../docs/operations.md)
