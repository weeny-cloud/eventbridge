# Compatibility, failure and throughput tests

## Rules and SQS behavior

Use Python 3, boto3 1.40.72, and a disposable EventBridge and SQS environment. The same SDK test creates a named bus, updates its description and tags, adds a nested invoice rule, and routes to Standard and FIFO queues. It publishes a mixed batch, verifies the event envelope, toggles the rule, updates target input and removes the resources it created. The local fixture additionally checks signed requests, target grants and the missing-bus contract.

```sh
python3 -m venv .venv
.venv/bin/pip install 'boto3==1.40.72' 'nats-py==2.12.0'
.venv/bin/python tests/recovery.py --binary target/release/weeny-eventbridge \
  --queue-binary /path/to/weeny-queue --aws-cli "$(command -v aws)"
```

For AWS, use an explicitly authorized test profile and empty, disposable queues in the same region. Grant `events.amazonaws.com` permission to send from the test account to those queues and enable content-based deduplication on the FIFO queue. The script consumes and deletes the received test messages. Use a propagation wait for AWS rule and target changes.

```sh
.venv/bin/python tests/contract.py --profile EVENTBRIDGE_TEST --region us-east-1 \
  --standard-url "$TEST_STANDARD_URL" --fifo-url "$TEST_FIFO_URL" --propagation-seconds 15
```

## Recovery topology

The local suite starts three voters on one Linux host. It acknowledges a ten-event batch while HTTPS is offline, kills the bus leader, verifies independent SQS receipt, restarts HTTPS and reconciles both destinations with the ledger. It also kills the active leader while an HTTPS receipt is durable and its response is held, checks the resulting duplicate and attempt history, tests refusal without quorum, replaces a voter, and restores a backup into a new three-voter cluster.

The same driver can use three independent Linux hosts with SSH access. Run it on a Linux driver with the Queue binary, a private IPv4 address reachable by all voters, and passwordless SSH to each disposable host. The binary architectures must match across all voters and the driver. Each host needs a reachable private network port range for the temporary listeners. The driver checks distinct Linux boot IDs. Verify independent machines and disks as part of the test topology.

```sh
.venv/bin/python tests/recovery.py --binary target/release/weeny-eventbridge \
  --queue-binary /path/to/weeny-queue --fault-only \
  --driver-address "$DRIVER_IPV4" \
  --node "$VOTER1_IP=$VOTER1_SSH" --node "$VOTER2_IP=$VOTER2_SSH" --node "$VOTER3_IP=$VOTER3_SSH"
```

**Qualification gaps:** Three independent Linux hosts and authorized real AWS credentials were unavailable for the local run. Process SIGKILL, LinuxKit storage and local cluster recovery do not establish host or power-loss behavior across independent failure domains.

## Qualify a production topology

Use disposable machines with the same disk class, filesystem and memory limits as the intended deployment. Drive steady traffic with a realistic envelope size and target fan-out for long enough to include a snapshot, backup and retention sweep. Record publish p99, oldest due work, database and WAL growth, disk headroom during snapshot creation, and peak voter RSS. Compare acknowledgement IDs with the receipts and ledger. Validate both duplicate handling and drain time after a temporary destination outage.

Stop one entire voter host during the run and verify the other two continue acknowledging. Start an empty replacement and verify it installs the snapshot and restores a majority after either original voter is stopped. Separately, fence all old nodes and restore an application backup into three fresh directories. Confirm the recovery point, outstanding work and credential bindings before reopening traffic. Record the measured recovery time and any duplicate destination receipts.

## Throughput and failure comparison

For the production-broker comparison, run [NATS JetStream](https://github.com/nats-io/nats-server) with three file-backed replicas, `sync_interval: always` and two replicated durable pull consumers. Each candidate uses the same Weeny Queue journal and TLS receiver, a nested field filter, 10% unmatched events and roughly 1 KiB per event. Weeny commits the fan-out with the publish. JetStream commits the event to its retained stream and the two provisioned consumers independently evaluate the payload. The JetStream adapter acknowledges only after the destination replies and is included in resource totals.

```sh
.venv/bin/python bench/run.py weeny --eventbridge /path/to/weeny-eventbridge \
  --queue /path/to/weeny-queue --events 300 --rate 100 --batch 10 \
  --fixture /tmp/weeny-trial --output raw/weeny.json
.venv/bin/python bench/run.py jetstream --nats-server /path/to/nats-server \
  --queue /path/to/weeny-queue --events 300 --rate 100 --batch 10 \
  --fixture /tmp/nats-trial --output raw/nats.json
```

Add `--fault` to both runs to start with HTTPS offline, kill the active Raft or stream leader after publish acknowledgement, and reopen HTTPS after a replacement leader is observed and at least two seconds have elapsed. The producer groups individual JetStream publish acknowledgements into batches of the same size as the signed EventBridge calls. Report p99 publish acknowledgement separately from the first caller-to-SQS long-poll observation and the first caller-to-HTTPS arrival. The observations include transport and receiver overhead. Resource figures include the broker processes, Queue and the JetStream filtering and delivery adapter. The common driver and reporting receiver are outside those totals. Per-event timestamps, acknowledged IDs, destination observations, missing IDs and duplicates are in the raw files. The host, replica placement and storage limits follow the chosen fixture.

[Floci](https://floci.io/floci/services/eventbridge/) and [Overcast](https://overcast.sh/docs/services/eventbridge/) provide AWS-shaped development environments. Compare their EventBridge and bundled SQS using the same SDK contract. [Knative Eventing with Kafka](https://knative.dev/docs/eventing/brokers/broker-types/kafka-broker/) is an alternative for filtered HTTP on a Kubernetes platform. Its additional control plane was outside this initial comparison.


For the emulator fixtures, pass the extracted Linux executable of each pinned image:

```sh
.venv/bin/python bench/compare_sdk.py floci --binary /path/to/floci \
  --fixture /tmp/floci-contract --output raw/floci.json
.venv/bin/python bench/compare_sdk.py overcast --binary /path/to/overcast \
  --fixture /tmp/overcast-contract --output raw/overcast.json
```

[Measured ARM64 LinuxKit results, exact versions and raw data](../bench/results/README.md)

[JetStream source comparison, optimized implementation, native and host-backed measurements](../bench/results/performance-pass.md)

[Ledger write amplification, native publish latency and cross-version recovery](../bench/results/ledger-write-pass.md)

[Direct JetStream consumers, adapter scheduling, and publish-only saturation](../bench/results/jetstream-native.md)

[Publish, replication and delivery performance measurements](../bench/results/publish-pipeline.md)
