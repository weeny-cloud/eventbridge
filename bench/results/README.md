# ARM64 Linux results · 29 November 2026

Three voter processes per candidate ran on one ARM64 LinuxKit host in a 4 CPU, 2 GiB container. Both used separate state directories on the same host-backed persistent mount, the same Weeny Queue journal at `7879355`, and the same TLS receiver. Weeny EventBridge used build `597dae9`. JetStream 2.15.3 used three replicas, file storage and `sync_interval: always`. Each healthy profile ran twice with fresh state and reversed candidate order. The [raw traces and exact binary digests](arm64-linuxkit-2026-11-29.json.gz) contain every publish result and observed destination ID. [Test method](../../docs/benchmarks.md)

[Follow-up performance pass and new comparative measurements](performance-pass.md)

## Healthy delivery

Rates include the time from the first offered publish to the final acknowledgement or destination observation. P99 destination latency is measured from the caller starting publish to the first matching arrival. CPU is measured as average cores used by the brokers, the shared Queue, and the JetStream adapter where applicable. RSS is the peak of their aggregate resident memory. All healthy trials delivered every matched event to both destinations, with zero observed duplicates.

| Offered cohort | Broker | Accepted/s through drain | p99 publish ack | p99 SQS arrival | p99 HTTPS arrival | Avg CPU cores | Peak RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 400 at 100/s, singles | Weeny | 100.1–100.2 | 12.1–14.2 ms | 60.1–60.2 ms | 64.5–64.8 ms | 0.65–0.66 | 47.5–47.6 MiB |
| 400 at 100/s, singles | JetStream | 100.2 | 1.4–1.5 ms | 3.8–4.8 ms | 9.4–12.5 ms | 0.75–0.76 | 133.9–135.1 MiB |
| 1,500 at 1,000/s, batches of 10 | Weeny | 276.5–285.1 | 45.1–58.7 ms | 3.75–3.91 s | 3.75–3.91 s | 1.53–1.57 | 53.5 MiB |
| 1,500 at 1,000/s, groups of 10 | JetStream | 419.6–430.4 | 6.5–8.3 ms | 342–396 ms | 1.98–2.07 s | 1.86–1.88 | 177.6–180.0 MiB |

## Leader kill with HTTPS offline

Each trial acknowledged 100 events while HTTPS was offline. Ninety matched both destinations. After the leader kill, the driver restored HTTPS when it observed a new leader and at least two seconds had elapsed. Recovery timing reflects each stack's client-visible detection and delivery path. The observer recorded zero missing events in all four fault trials.

| Broker and trial | p99 publish ack | p99 SQS arrival | p99 HTTPS arrival | Kill to leader observed | Restore to last HTTPS arrival | SQS receipts before restore | SQS / HTTPS duplicates | Avg CPU / peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Weeny A | 12.7 ms | 2.60 s | 2.94 s | 2.50 s | 0.18 s | 73 | 3 / 0 | 0.145 / 35.6 MiB |
| Weeny B | 17.4 ms | 2.31 s | 5.11 s | 2.31 s | 2.48 s | 90 | 3 / 0 | 0.140 / 35.2 MiB |
| JetStream A | 4.2 ms | 27.8 ms | 15.05 s | 4.21 s | 10.83 s | 90 | 0 / 0 | 0.144 / 123.9 MiB |
| JetStream B | 4.2 ms | 15.03 s | 7.10 s | 6.34 s | 0.69 s | 84 | 0 / 0 | 0.155 / 125.2 MiB |

Both stacks took about 15 seconds to settle their last outstanding attempts in these fault trials. Weeny's two trials recorded three duplicate SQS deliveries each. The JetStream run tails depended on which consumer still had pending work at the leader kill. Its benchmark adapter uses a 15-second ack wait and delayed NAK retry. The separate Weeny send-boundary test intentionally produced duplicate HTTPS delivery with a stable ID.

An earlier fixture used Docker's writable overlay. The filesystem had zero allocatable space and JetStream refused writes with 503 / 10023 (`insufficient resources`). The reported trials use the same persistent mount for both candidates.

## AWS-shaped emulator behavior

| Disposable local backend | Default rule to Standard and FIFO | Shared named-bus and Rules contract |
| --- | --- | --- |
| Weeny EventBridge + Weeny Queue | Passed | Passed |
| Floci 2.5.0, WAL | Both passed | Failed the assertion that a second `PutRule` preserves the original tags |
| Overcast 0.0.1-alpha.44, disk-backed | Both passed | Describing the named bus by ARN failed the ARN equality assertion |

The emulator probes use boto3 over each emulator's normal EventBridge and bundled SQS endpoints. They are behavior checks and include no durability claims. The Floci runner uses the native ARM64 binary from the pinned image layer. Overcast uses the native pinned image executable. Live AWS parity and failure across independent physical hosts remain unqualified.
