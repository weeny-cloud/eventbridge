# Queue a receipt and notify a reporting app on Weeny Cloud

An existing AWS SDK publishes an invoice-paid event. One rule matches it, and Weeny EventBridge sends a receipt job to SQS and POSTs the event to your reporting app. Each send has its own retry history.

## Set up the server

Use a Linux Weeny server with persistent storage, an SQS Standard queue named `invoice-receipts`, and a reporting endpoint you control that accepts an HTTPS JSON POST. You can run [Weeny Queue](https://github.com/weeny-cloud/queue#try-it) on the same server. Set its public URL to the address used by EventBridge, such as `http://127.0.0.1:9324`. Create the queue with your existing SQS client. For AWS SQS, use the actual queue URL and credentials scoped to that queue.

Open the server with `npx weeny-cloud ssh`. The server needs Python 3 with venv, OpenSSL, and curl with SigV4 support. Copy the architecture-matched EventBridge archive and its checksum onto the server. From the directory containing both files, run the following commands. Replace the filename for ARM64.

```sh
archive=weeny-eventbridge-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
install -d /workspace/invoice-events
install -m 0755 weeny-eventbridge /workspace/invoice-events/
install -m 0644 packaging/recipe/start.sh packaging/recipe/workflow.py /workspace/invoice-events/
cd /workspace/invoice-events
id -u invoice-events >/dev/null 2>&1 ||
  useradd --system --user-group --no-create-home --shell /usr/sbin/nologin invoice-events
install -d -m 0700 -o invoice-events -g invoice-events /data/invoice-events
```

Configure the app's managed environment. Use the reporting app's real URL and bearer token. Supply the existing queue's credentials. The example defaults to the local AWS account ID `000000000000` and `us-east-1`.

```sh
weeny env invoice-events EVENTS_ACCESS_KEY="invoice-$(openssl rand -hex 8)" \
  EVENTS_SECRET_KEY="$(openssl rand -hex 32)" \
  EVENTS_REGION=us-east-1 \
  RECEIPT_QUEUE_URL='http://127.0.0.1:9324/000000000000/invoice-receipts' \
  QUEUE_ACCESS_KEY="$QUEUE_ACCESS_KEY" QUEUE_SECRET_KEY="$QUEUE_SECRET_KEY" \
  REPORTING_URL='https://reporting.example.com/invoices' REPORTING_TOKEN="$REPORTING_TOKEN"

weeny deploy invoice-events --port 8700 --user invoice-events \
  --build 'python3 -m venv .venv && .venv/bin/pip install boto3==1.40.72' \
  --health 'curl -fsS http://127.0.0.1:8700/readyz' -- sh start.sh
```

Keep the EventBridge listener on loopback for this recipe. Retain `/data/invoice-events` across redeploys.

## Send an invoice

```sh
weeny exec invoice-events -- .venv/bin/python workflow.py install-rule
weeny exec invoice-events -- .venv/bin/python workflow.py publish --invoice-id invoice-100
```

The producer uses boto3's regular `events.put_events` call. It prints the accepted event ID. Your existing receipt worker sees the event envelope on SQS. The reporting app receives the same envelope. Use the SQS `WeenyDeliveryId` attribute and the HTTPS `X-Weeny-Delivery-Id` header to deduplicate receiver side effects.

To view both delivery records, replace `EVENT_ID` with the event ID returned above, then run this command on the server. It signs the request using the app's managed credentials.

```sh
weeny exec invoice-events -- sh -c '
  curl -fsS --aws-sigv4 "aws:amz:${EVENTS_REGION:-us-east-1}:events" \
    --user "$EVENTS_ACCESS_KEY:$EVENTS_SECRET_KEY" \
    "http://127.0.0.1:8700/deliveries?event_id=$1"
' sh EVENT_ID
```

Both targets should reach `delivered`. You can verify independent retry by briefly taking a test reporting endpoint offline, publishing a different invoice, and checking that the receipt appears before reporting recovers.

This is a standalone deployment. See [three-voter setup, backup and restore](operations.md) for multi-host operation.
