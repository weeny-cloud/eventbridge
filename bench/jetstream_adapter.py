"""Two JetStream durable consumers for the benchmark's SQS and HTTPS route."""

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import sys

import nats
from nats.errors import Error as NatsError, TimeoutError as NatsTimeout
from nats.js.api import AckPolicy, ConsumerConfig
import urllib3

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))

from fixture import client


STREAM = "INVOICES"
SUBJECT = "invoice.events"
SOURCE = "benchmark.invoices"


def attribute(body):
    return {"DataType": "String", "StringValue": body}


async def run(args):
    nc = await nats.connect(args.servers.split(","), connect_timeout=2, reconnect_time_wait=.25,
                            max_reconnect_attempts=-1)
    js = nc.jetstream(timeout=3)
    sqs = client("sqs", args.sqs_endpoint)
    https = urllib3.PoolManager(maxsize=args.concurrency, block=True, ca_certs=args.ca,
                                timeout=urllib3.Timeout(total=5, connect=2), retries=False)

    def send(event, target):
        identity = sha256(f"{event['id']}\0{target}".encode()).hexdigest()
        body = json.dumps(event, separators=(",", ":"), sort_keys=True)
        if target == "receipt":
            sqs.send_message(QueueUrl=args.queue, MessageBody=body,
                             MessageAttributes={"WeenyEventId": attribute(event["id"]),
                                                "WeenyDeliveryId": attribute(identity)})
            return
        response = https.request("POST", args.https, body=body.encode(), redirect=False,
                                 headers={"Content-Type": "application/json",
                                          "Authorization": "Bearer isolated-receiver",
                                          "X-Weeny-Event-Id": event["id"],
                                          "X-Weeny-Delivery-Id": identity})
        if response.status not in range(200, 300):
            raise OSError(f"receiver returned HTTP {response.status}")

    async def deliver(message, target):
        event = json.loads(message.data)
        if event["source"] == SOURCE and event["detail-type"] == "Invoice paid" and event["detail"]["paid"] is True:
            try:
                await asyncio.to_thread(send, event, target)
            except Exception:
                await message.nak(delay=min(2 ** min(message.metadata.num_delivered - 1, 6), 60))
                return
        await message.ack_sync(timeout=3)

    async def worker(sub, target, batch_size):
        while True:
            try:
                batch = await sub.fetch(batch=batch_size, timeout=.05)
                await asyncio.gather(*(deliver(message, target) for message in batch))
            except (NatsTimeout, NatsError):
                await asyncio.sleep(.02)

    tasks = []
    for target in ("receipt", "reporting"):
        await js.add_consumer(STREAM, config=ConsumerConfig(
            durable_name=target, ack_policy=AckPolicy.EXPLICIT, ack_wait=15,
            num_replicas=3, max_ack_pending=128, filter_subject=SUBJECT))
        slots, batch_size = (args.concurrency, 1) if args.pipeline else (1, args.concurrency)
        for _ in range(slots):
            sub = await js.pull_subscribe(SUBJECT, durable=target, stream=STREAM)
            tasks.append(asyncio.create_task(worker(sub, target, batch_size)))
    Path(args.ready).touch()
    await asyncio.gather(*tasks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("servers", "queue", "sqs-endpoint", "https", "ca", "ready"):
        parser.add_argument(f"--{field}", required=True)
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--pipeline", action="store_true")
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
