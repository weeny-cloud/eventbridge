# Weeny EventBridge

A durable Rust event bus for Linux. Use the AWS EventBridge Rules CLI and SDKs to publish events, manage buses and rules, and route matches to SQS Standard or FIFO. Route the same event to a local bus, an operator-configured HTTPS endpoint, or a named Linux job. Transform target input and archive matching events for replay.

Run one process with SQLite or three voting members with Raft. Publish acknowledgements follow durable commit of the event and its matched deliveries. Each target retries independently. Receivers can deduplicate with a stable delivery ID, and operators can reconcile attempts through the signed ledger.

## Try it

Build the binary with stable Rust or use a Linux archive from the project's Actions artifacts.

```sh
cargo build --release --locked
cp packaging/config.example.json config.json
# Set the local credential, receipt queue and reporting endpoint in config.json.
target/release/weeny-eventbridge serve --config config.json --data-dir ./eventbridge-data
```

[Run the invoice-to-receipt-and-reporting workflow on Weeny Cloud](docs/weeny-cloud.md) · [AWS API and pattern coverage](docs/compatibility.md) · [Clustering, delivery history and recovery](docs/operations.md)

## Verification

The local ARM64 Linux fixture passed the AWS CLI and boto3 with Weeny Queue, including Standard and FIFO sends. Three voter processes on the same Linux host recovered all ten acknowledged events through a leader kill and a destination outage. A separate crash after the HTTPS receiver persisted the send produced two acceptances with the same delivery ID. The ledger recorded an unknown first attempt and an accepted retry. The fixture also verified majority-loss refusal, voter replacement, and logical backup restore into a fresh cluster.

The current Linux benchmark measures both the signed SQS and HTTPS routes and JetStream's direct NATS path. Weeny drained the shared SQS and HTTPS workload faster on the tested runners. Native JetStream kept up with the 1,000 events/s mixed burst to two NATS consumers and had lower publish p99 at 5,000 events/s without consumers. [Current comparison and raw traces](bench/results/jetstream-native.md) · [Earlier host-backed results](bench/results/README.md) · [Method and qualification status](docs/benchmarks.md)

## License

MIT. The SigV4, Raft storage, and delivery implementations build on [Weeny Scheduler](https://github.com/weeny-cloud/scheduler). [Weeny Queue](https://github.com/weeny-cloud/queue) supplies the SQS-compatible queue used in the integration tests.
