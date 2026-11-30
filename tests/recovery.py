"""Prove EventBridge acknowledgement, fan-out, lost send result, and Raft recovery."""

import argparse
from collections import Counter
import contextlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
from time import monotonic
from urllib.error import HTTPError

import boto3
from botocore.exceptions import ClientError

from contract import SDK_CONFIG, collect, error_code, publish, run as contract
from fixture import (ACCESS, REGION, SECRET, Node, Queue, Receiver, RemoteNode, client, eventual,
                     history, http, https_arn, initialize, leader, settings)


SOURCE = "example.invoices"
RULE = "invoice-received"


def setup_rule(events, name, source, targets):
    events.put_rule(Name=name, EventPattern=json.dumps({
        "source": [source], "detail-type": ["Invoice paid"], "detail": {"paid": [True]}}))
    result = events.put_targets(Rule=name, Targets=targets)
    assert result["FailedEntryCount"] == 0, result


def ids(result):
    assert result["FailedEntryCount"] == 0, result
    return {entry["EventId"] for entry in result["Entries"]}


def completed(node, event_ids, each=2):
    items = [item for item in history(node.endpoint) if item["event_id"] in event_ids]
    if len(items) != each * len(event_ids):
        return None
    if any(item["outcome"] not in ("delivered", "dead_lettered", "failed", "expired", "dead_letter_failed")
           for item in items):
        return None
    return items


def receipts_for(queue, queue_url, events, sends=None):
    sends = {} if sends is None else sends
    observed = set(sends)
    end = monotonic() + 25
    while monotonic() < end:
        result = queue.receive_message(QueueUrl=queue_url, WaitTimeSeconds=1,
                                       MessageAttributeNames=["All"], MaxNumberOfMessages=10)
        messages = result.get("Messages", [])
        if not messages and observed == events:
            break
        for message in messages:
            event_id = json.loads(message["Body"])["id"]
            if event_id in events:
                attrs = message["MessageAttributes"]
                assert attrs["WeenyEventId"]["StringValue"] == event_id
                delivery_id = attrs["WeenyDeliveryId"]["StringValue"]
                sends.setdefault(event_id, {"id": delivery_id, "message_ids": set()})
                assert sends[event_id]["id"] == delivery_id
                sends[event_id]["message_ids"].add(message["MessageId"])
                observed.add(event_id)
            queue.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    assert observed == events, (events - observed, observed - events)
    return sends


def verify_sigv4(node, aws_cli=None):
    assert error_code(lambda: client("events", node.endpoint, "wrong-test-secret").list_rules()) == "InvalidSignatureException"
    try:
        http(f"{node.endpoint}/deliveries")
    except HTTPError as error:
        assert error.code == 403
    else:
        raise AssertionError("unsigned ledger request succeeded")
    if aws_cli:
        cli = subprocess.run([aws_cli, "--endpoint-url", node.endpoint, "events", "list-event-buses",
                              "--output", "json"], capture_output=True, text=True, check=True, timeout=15,
                             env={**os.environ, "AWS_ACCESS_KEY_ID": ACCESS, "AWS_SECRET_ACCESS_KEY": SECRET,
                                  "AWS_SESSION_TOKEN": "", "AWS_DEFAULT_REGION": REGION, "AWS_PAGER": ""})
        assert json.loads(cli.stdout)["EventBuses"][0]["Name"] == "default"


def remote_fixture(argv):
    nodes = []
    boot = set()
    addresses = set()
    for entry in argv:
        address, ssh = entry.split("=", 1)
        if address in addresses:
            raise ValueError("Each disposable proof host must have a distinct advertised address")
        addresses.add(address)
        identity = subprocess.check_output(
            ["ssh", "-o", "BatchMode=yes", "--", ssh, "uname -s; cat /proc/sys/kernel/random/boot_id"],
            text=True, timeout=20).splitlines()
        assert len(identity) == 2 and identity[0] == "Linux", identity
        boot.add(identity[1])
        nodes.append((address, ssh))
    assert len(nodes) == len(boot) == 3, "provide three separate Linux boot identities"
    return nodes


def run(args, folder):
    remote = remote_fixture(args.node) if args.node else []
    bind = "0.0.0.0" if remote else "127.0.0.1"
    queue = Queue(args.queue_binary, folder, bind, args.driver_address)
    receiver = Receiver(folder, bind, args.driver_address)
    with contextlib.ExitStack() as cleanup:
        cleanup.callback(queue.kill)
        cleanup.callback(receiver.stop)
        queue.start()
        standard = queue.create("receipt")
        fifo = queue.create("receipt-fifo.fifo")
        dlq = queue.create("dead-letter")
        config = folder / "config.json"
        config.write_text(json.dumps(settings(queue, receiver)))

        def make_node(label, node_id=None, host_index=0):
            if node_id and remote:
                node = RemoteNode(args.binary, folder, config, label, node_id, *remote[host_index])
            else:
                node = Node(args.binary, folder, config, label, node_id)
            cleanup.callback(node.remove_files)
            cleanup.callback(node.kill)
            return node

        if not args.fault_only:
            standalone = make_node("standalone")
            standalone.start()
            verify_sigv4(standalone, args.aws_cli)
            contract(standalone.client, queue.client, standard, fifo, weeny=True)
            rejected = boto3.client("events", endpoint_url=standalone.endpoint, region_name=REGION,
                                    aws_access_key_id="restricted-test-key",
                                    aws_secret_access_key="restricted-test-secret", config=SDK_CONFIG)
            rejected.put_rule(Name="ungated-admin", EventPattern='{"source":["restricted"]}')
            reply = rejected.put_targets(Rule="ungated-admin", Targets=[{"Id": "denied", "Arn": standard[1]}])
            assert reply["FailedEntryCount"] == 1
            missing = ids(publish(standalone.client, SOURCE, [{"paid": True}], "missing-bus"))
            retained = http(f"{standalone.endpoint}/events/{next(iter(missing))}", signed=True)
            assert retained["bus"] == "missing-bus" and history(standalone.endpoint, next(iter(missing))) == []
            standalone.kill()
            print("PASS standalone SDK, SigV4, destination permission and missing-bus contract", flush=True)

        print(f"Fault topology: {'three separate Linux boot identities; verify distinct backing hosts operationally' if remote else 'three processes on one ' + platform.system() + ' host'}",
              flush=True)
        nodes = [make_node(f"voter-{index}", index, index - 1) for index in range(1, 4)]
        for node in nodes:
            node.start()
        initial = initialize(nodes)
        setup_rule(initial.client, RULE, SOURCE, [
            {"Id": "receipt", "Arn": standard[1]}, {"Id": "reporting", "Arn": https_arn("reporting")},
        ])

        # Keep reporting offline during acceptance, a leader SIGKILL, and receipt delivery.
        event_ids = ids(publish(initial.client, SOURCE, [{"paid": True, "case": f"outage-{n}"} for n in range(10)]))
        initial.kill()
        survivor_nodes = [node for node in nodes if node is not initial]
        successor = leader(survivor_nodes)
        sends = receipts_for(queue.client, standard[0], event_ids)
        assert not receiver.arrivals
        receiver.start()
        outcomes = eventual(lambda: completed(successor, event_ids), 45)
        sends = receipts_for(queue.client, standard[0], event_ids, sends)
        reporting = {delivery_id for _, event_id, delivery_id, _ in receiver.arrivals if event_id in event_ids}
        https_counts = Counter(event_id for _, event_id, _, _ in receiver.arrivals)
        assert https_counts.keys() == event_ids
        assert all(v["delivery_id"] == sends[v["event_id"]]["id"]
                   and v["destination_message_id"] in sends[v["event_id"]]["message_ids"]
                   for v in outcomes if v["target_id"] == "receipt")
        assert {v["delivery_id"] for v in outcomes if v["target_id"] == "reporting"} == reporting
        assert {v["outcome"] for v in outcomes} == {"delivered"}
        sqs_duplicates = sum(len(item["message_ids"]) - 1 for item in sends.values())
        https_duplicates = sum(https_counts.values()) - len(https_counts)
        print(f"PASS outage + leader SIGKILL: {len(event_ids)} acknowledged, {len(sends)} receipts, "
              f"{len(reporting)} HTTPS, {len(outcomes)} ledger outcomes; "
              f"duplicates SQS={sqs_duplicates} HTTPS={https_duplicates}", flush=True)

        # Freeze the HTTPS response after the receiver fsyncs the send and kill the active sender.
        initial.start()
        boundary = leader(nodes)
        receiver.hold = "after-send"
        event_id, = ids(publish(boundary.client, SOURCE, [{"paid": True, "case": receiver.hold}]))
        assert receiver.accepted.wait(10), receiver.arrivals
        boundary.kill()
        receiver.release.set()
        survivor_nodes = [node for node in nodes if node is not boundary]
        successor = leader(survivor_nodes)
        outcomes = eventual(lambda: completed(successor, {event_id}), 45)
        reporting = [row for row in outcomes if row["target_id"] == "reporting"][0]
        copies = [item[2] for item in receiver.arrivals if item[1] == event_id]
        assert copies == [reporting["delivery_id"]] * 2, copies
        assert [call["outcome"] for call in reporting["attempts"]] == ["unknown", "accepted"], reporting
        assert receipts_for(queue.client, standard[0], {event_id})
        print("PASS after-send crash: 2 HTTPS accepts, 1 stable delivery ID, unknown then accepted", flush=True)

        setup_rule(successor.client, "deadletter", "example.deadletter", [{
            "Id": "reject", "Arn": https_arn("rejected"), "DeadLetterConfig": {"Arn": dlq[1]},
            "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 60},
        }])
        dlq_id, = ids(publish(successor.client, "example.deadletter", [{"paid": True}]))
        message = collect(queue.client, dlq[0], 1)[0]
        row, = eventual(lambda: completed(successor, {dlq_id}, 1))
        assert row["outcome"] == "dead_lettered" and [a["outcome"] for a in row["attempts"]] == ["rejected", "accepted"]
        assert json.loads(message["Body"])["id"] == dlq_id
        attrs = message["MessageAttributes"]
        assert {"RULE_ARN", "TARGET_ARN", "ERROR_CODE", "ERROR_MESSAGE", "RETRY_ATTEMPTS", "WeenyDeliveryId"} <= attrs.keys()
        assert attrs["WeenyDeliveryId"]["StringValue"] == row["delivery_id"]
        print("PASS permanent failure to signed SQS Standard DLQ", flush=True)

        replacement = make_node("replacement-4", 4, nodes.index(boundary))
        replacement.start()
        eventual(lambda: successor.admin("status")["purged"], 15)
        successor.admin("replace", {"failed": boundary.node_id, "new_id": replacement.node_id,
                                    "address": replacement.cluster_url})
        live = [*survivor_nodes, replacement]
        # A different original voter now fails. The replacement must make a majority.
        successor.kill()
        pair = [node for node in live if node is not successor]
        majority = leader(pair)
        assert len(history(majority.endpoint, event_id)) == 2
        print("PASS failed voter replaced and its vote restored quorum", flush=True)

        for node in pair:
            if node is not majority:
                node.kill()
        try:
            result = publish(majority.client, "example.minority", [{"paid": True, "case": "minority"}])
        except ClientError as failure:
            assert failure.response["ResponseMetadata"]["HTTPStatusCode"] == 503, failure
        else:
            raise AssertionError(f"minority acknowledged a publish: {result}")
        for node in pair:
            if node is not majority:
                node.start()
        majority = leader(pair)
        print("PASS no successful publish without a majority", flush=True)

        receiver.stop()
        pending, = ids(publish(majority.client, SOURCE, [{"paid": True, "case": "backup-pending"}]))
        receipts_for(queue.client, standard[0], {pending})

        def backup_ready():
            rows = {item["target_id"]: item["outcome"] for item in history(majority.endpoint, pending)}
            return rows.get("receipt") == "delivered" and rows.get("reporting") in ("pending", "in_flight")

        eventual(backup_ready)
        backup = folder / "application-backup.sqlite"
        majority.backup(backup)
        for node in live:
            node.kill()
        restore_nodes = [make_node(f"restored-{n}", n + 10, n - 1) for n in range(1, 4)]
        for node in restore_nodes:
            node.restore(backup)
            node.start()
        restored = initialize(restore_nodes)
        assert len(history(restored.endpoint, event_id)) == 2
        assert http(f"{restored.endpoint}/events/{pending}", signed=True)["event"]["id"] == pending
        before = {row["delivery_id"] for row in history(restored.endpoint, pending)}
        receiver.start()
        after = eventual(lambda: completed(restored, {pending}), 45)
        assert {row["delivery_id"] for row in after} == before
        assert {row["outcome"] for row in after} == {"delivered"}
        metrics = http(f"{restored.endpoint}/metrics")
        assert "weeny_eventbridge_accepted_events" in metrics
        assert 'weeny_eventbridge_deliveries{outcome="delivered"}' in metrics
        print("PASS logical backup restored into three fresh voters, including pending work and history", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--queue-binary", type=Path, required=True)
    parser.add_argument("--aws-cli")
    parser.add_argument("--node", action="append", default=[], help="disposable Linux voter IPv4=SSH destination")
    parser.add_argument("--driver-address", default="127.0.0.1", help="driver IPv4 reachable by all voters")
    parser.add_argument("--fault-only", action="store_true")
    parser.add_argument("--artifacts", type=Path, help="keep local fixture logs and state in this empty directory")
    args = parser.parse_args()
    args.binary, args.queue_binary = args.binary.resolve(), args.queue_binary.resolve()
    if args.node and (len(args.node) != 3 or args.driver_address == "127.0.0.1"):
        parser.error("pass exactly three disposable --node entries and a reachable --driver-address")
    if args.artifacts:
        args.artifacts.mkdir(parents=True, exist_ok=False)
        run(args, args.artifacts.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="weeny-eventbridge-test-") as folder:
            run(args, Path(folder))


if __name__ == "__main__":
    main()
