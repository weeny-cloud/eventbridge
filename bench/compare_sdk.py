"""Run the shared SDK contract and isolate basic delivery on a disposable emulator."""

import argparse
from contextlib import suppress
import json
import os
from pathlib import Path
import sys
from time import monotonic
import traceback
from urllib.parse import urlsplit
from uuid import uuid4

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))

from contract import SDK_CONFIG, collect, publish, run as contract
from fixture import REGION, Process, eventual, free_port, url


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=("floci", "overcast"))
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--fixture", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    folder = args.fixture.resolve()
    folder.mkdir(parents=True, exist_ok=False)
    port = free_port()
    endpoint = url(port)
    state = folder / "state"
    state.mkdir()
    if args.backend == "floci":
        command = [args.binary]
        settings = {"QUARKUS_HTTP_HOST": "127.0.0.1", "QUARKUS_HTTP_PORT": str(port),
                    "FLOCI_STORAGE_MODE": "wal", "FLOCI_STORAGE_PERSISTENT_PATH": str(state)}
    else:
        command = [args.binary, "serve", "--ui-port", "0"]
        settings = {"OVERCAST_PORT": str(port), "OVERCAST_LISTEN": "127.0.0.1",
                    "OVERCAST_DATA_DIR": str(state)}
    emulator = Process()
    emulator.launch(command, folder / "emulator.log", env={**os.environ, **settings})
    clients = dict(endpoint_url=endpoint, region_name=REGION, aws_access_key_id="test",
                   aws_secret_access_key="test", config=SDK_CONFIG)
    events, sqs = (boto3.client(name, **clients) for name in ("events", "sqs"))
    results = []

    def probe(name, fn):
        started = monotonic()
        try:
            result = fn()
            row = {"check": name, "status": "pass", "duration_s": round(monotonic() - started, 3)}
            if result is not None:
                row["result"] = result
        except Exception as error:
            row = {"check": name, "status": "fail", "duration_s": round(monotonic() - started, 3),
                   "error_type": type(error).__name__, "error": str(error),
                   "check_failed_at": traceback.extract_tb(error.__traceback__)[-1].line}
        results.append(row)
        print(json.dumps(row), flush=True)

    def queue(name, fifo=False):
        attributes = {"FifoQueue": "true", "ContentBasedDeduplication": "true"} if fifo else {}
        result = sqs.create_queue(QueueName=name + (".fifo" if fifo else ""), Attributes=attributes)
        queue_url = endpoint + urlsplit(result["QueueUrl"]).path
        arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        return queue_url, arn

    def delivery(fifo):
        key = uuid4().hex[:12]
        source, rule = f"example.invoices.{key}", f"invoice-{key}"
        queue_url, queue_arn = queue(rule, fifo)
        try:
            events.put_rule(Name=rule, EventPattern=json.dumps({"source": [source], "detail": {"paid": [True]}}))
            target = {"Id": "invoice", "Arn": queue_arn}
            if fifo:
                target["SqsParameters"] = {"MessageGroupId": "invoices"}
            result = events.put_targets(Rule=rule, Targets=[target])
            assert result["FailedEntryCount"] == 0, result
            batch = publish(events, source, [{"paid": True, "id": key}, {"paid": False, "id": key}])
            assert batch["FailedEntryCount"] == 0 and len(batch["Entries"]) == 2, batch
            message, = collect(sqs, queue_url, 1, timeout=10)
            body = json.loads(message["Body"])
            assert body["id"] == batch["Entries"][0]["EventId"] and body["detail"]["id"] == key, body
            if fifo:
                assert message.get("Attributes", {}).get("MessageGroupId") == "invoices", message
            return {"accepted": 2, "delivered_match": 1, "nonmatching": 1}
        finally:
            with suppress(Exception):
                events.remove_targets(Rule=rule, Ids=["invoice"])
                events.delete_rule(Name=rule)

    try:
        eventual(lambda: sqs.list_queues() is not None, 20)
        probe("shared SDK contract", lambda: contract(events, sqs, queue("contract-standard"),
                                                       queue("contract-fifo", True)))
        probe("default rule to SQS Standard", lambda: delivery(False))
        probe("default rule to SQS FIFO", lambda: delivery(True))
    finally:
        emulator.kill()
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps({"backend": args.backend, "probes": results}, indent=2) + "\n")


if __name__ == "__main__":
    main()
