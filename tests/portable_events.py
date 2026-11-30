"""Exercise portable routing, worker, archive, and replay with real signed SDK calls."""
import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
from botocore.exceptions import ClientError

from contract import SDK_CONFIG, collect, error_code
from fixture import (ACCESS, ACCOUNT, REGION, Node, Process, Queue, distinct_port,
                     eventual, history, http, initialize, leader, queue_arn, settings, url)


def bus_arn(name):
    return f"arn:aws:events:{REGION}:{ACCOUNT}:event-bus/{name}"


def setup_rule(events, bus, name, targets):
    arn = events.put_rule(Name=name, EventBusName=bus,
                          EventPattern='{"source":["test.portable"]}')["RuleArn"]
    reply = events.put_targets(EventBusName=bus, Rule=name, Targets=targets)
    assert reply["FailedEntryCount"] == 0, reply
    return arn


def start_scheduler(binary, directory, node, used, stack):
    role = f"arn:aws:iam::{ACCOUNT}:role/events-test"
    key, secret = "scheduler-test-key", "scheduler-fixture-secret"
    endpoint = url(distinct_port(used))
    config = directory / "scheduler.json"
    config.write_text(json.dumps({
        "region": REGION, "account_id": ACCOUNT,
        "principals": {key: {"secret_key": secret, "roles": [role]}},
        "roles": {role: {"event_buses": {bus_arn("input"): {
            "url": node.endpoint, "credentials": {
                "access_key": "portable-publisher", "secret_key": "portable-publisher-secret",
            },
        }}}},
    }))
    process = Process()
    stack.callback(process.kill)
    process.launch([str(binary), "serve", "--config", str(config),
                    "--data-dir", str(directory / "scheduler"), "--listen", endpoint.removeprefix("http://")],
                   directory / "scheduler.log")
    eventual(lambda: http(f"{endpoint}/healthz"))
    client = boto3.client("scheduler", endpoint_url=endpoint, region_name=REGION,
                          aws_access_key_id=key, aws_secret_access_key=secret, config=SDK_CONFIG)
    return client, role


def start_worker(binary, directory, used, stack):
    token = "disposable-scheduler-worker-secret"
    worker = Process()
    stack.callback(worker.kill)
    worker_endpoint = url(distinct_port(used))
    worker_config = directory / "worker.json"
    worker_config.write_text(json.dumps({"jobs": {"report": {"argv": ["/bin/cat"]}}}))
    worker.launch([str(binary), "worker", "--config", str(worker_config),
                   "--data-dir", str(directory / "worker"), "--listen", worker_endpoint.removeprefix("http://")],
                  directory / "worker.log", env={**os.environ, "WEENY_SCHEDULER_WORKER_TOKEN": token})
    eventual(lambda: http(f"{worker_endpoint}/healthz"))
    return worker_endpoint, token


def run(args, folder):
    with ExitStack() as cleanup:
        queue = Queue(args.queue_binary.resolve(), folder)
        cleanup.callback(queue.kill)
        queue.start()
        output, secondary, forbidden = [queue.create(name) for name in ("output", "secondary", "forbidden")]
        used = {queue.port}
        config_file = folder / "events.json"
        candidate = args.binary.resolve()
        config = settings(queue)
        config["principals"]["portable-publisher"] = {
            "secret_key": "portable-publisher-secret", "publish_buses": ["input"],
        }
        config["principals"][ACCESS]["targets"] += [
            bus_arn("middle"), bus_arn("end")]
        nodes = [Node(candidate, folder, config_file, f"node-{n}", n, used_ports=used)
                 for n in (1, 2, 3)]
        scheduler = None
        if args.scheduler_binary:
            worker_endpoint, token = start_worker(args.scheduler_binary.resolve(), folder, used, cleanup)
            job_arn = f"arn:weeny:events:{REGION}:{ACCOUNT}:process/report"
            config["principals"][ACCESS]["targets"].append(job_arn)
            config["process_targets"] = {job_arn: {
                "worker_url": worker_endpoint, "token": token, "job": "report",
            }}
        config_file.write_text(json.dumps(config))
        for node in nodes:
            cleanup.callback(node.kill)
            node.start()
        current = initialize(nodes)
        events = current.client
        if args.scheduler_binary:
            scheduler, role = start_scheduler(args.scheduler_binary.resolve(), folder, current, used, cleanup)

        for name in ("input", "middle", "end"):
            events.create_event_bus(Name=name)
        setup_rule(events, "input", "forward", [{"Id": "middle", "Arn": bus_arn("middle")}])
        setup_rule(events, "middle", "second-hop", [{"Id": "end", "Arn": bus_arn("end")}])
        setup_rule(events, "end", "must-not-deliver", [{"Id": "end", "Arn": queue_arn("forbidden")}])

        transformer = {
            "InputPathsMap": {"names": "$.detail.items[*].name", "text": "$.detail.text"},
            "InputTemplate": '{"names":<names>,"text":"Got <text>","rule":<aws.events.rule-name>}',
        }
        targets = [{"Id": "output", "Arn": queue_arn("output"), "InputTransformer": transformer}]
        if scheduler:
            targets.append({"Id": "job", "Arn": job_arn, "InputTransformer": transformer})
        filtered = setup_rule(events, "middle", "output", targets)
        setup_rule(events, "middle", "secondary", [
            {"Id": "secondary", "Arn": queue_arn("secondary"), "InputPath": "$.detail.items[*].name"},
        ])
        archive = events.create_archive(
            ArchiveName="local", EventSourceArn=bus_arn("middle"), RetentionDays=2,
            EventPattern='{"source":["test.portable"]}')["ArchiveArn"]
        events.create_archive(ArchiveName="empty", EventSourceArn=bus_arn("middle"),
                              EventPattern='{"source":["test.other"]}')
        assert events.update_archive(ArchiveName="local", Description="updated")["ArchiveArn"] == archive
        listings = events.list_archives(EventSourceArn=bus_arn("middle"), Limit=1)
        subsequent = events.list_archives(EventSourceArn=bus_arn("middle"), Limit=1, NextToken=listings["NextToken"])
        assert {v["ArchiveName"] for v in listings["Archives"] + subsequent["Archives"]} == {"empty", "local"}
        assert {v["ArchiveName"] for v in events.list_archives(State="ENABLED")["Archives"]} == {"empty", "local"}
        assert error_code(lambda: events.list_archives(State="enabled")) == "ValidationException"
        assert error_code(lambda: events.list_archives(State="ENABLED", NamePrefix="local")) == "ValidationException"

        publisher = boto3.client("events", endpoint_url=current.endpoint, region_name=REGION,
                                 aws_access_key_id="portable-publisher",
                                 aws_secret_access_key="portable-publisher-secret", config=SDK_CONFIG)
        assert error_code(publisher.list_rules) == "AccessDeniedException"
        assert error_code(lambda: publisher.list_archives()) == "AccessDeniedException"
        payload = {"items": [{"name": "first"}, {"name": 'second "item"'}], "text": 'quoted "value"'}
        when = datetime.now(timezone.utc)
        entry = {"Source": "test.portable", "DetailType": "Portable", "Detail": json.dumps(payload)}
        denied = publisher.put_events(Entries=[dict(entry, EventBusName="middle")])
        assert denied["Entries"][0]["ErrorCode"] == "NotAuthorizedForEventBusException", denied
        if scheduler:
            when += timedelta(seconds=4)
            scheduler.create_schedule(
                Name="publisher", ScheduleExpression=f"at({when.replace(microsecond=0).strftime('%Y-%m-%dT%H:%M:%S')})",
                FlexibleTimeWindow={"Mode": "OFF"}, Target={
                    "Arn": bus_arn("input"), "RoleArn": role,
                    "EventBridgeParameters": {"Source": entry["Source"], "DetailType": entry["DetailType"]},
                    "Input": entry["Detail"],
                },
            )
        else:
            accepted = publisher.put_events(Entries=[dict(entry, EventBusName=bus_arn("input"), Time=when)])
            assert accepted["FailedEntryCount"] == 0, accepted
        expected = {"names": [v["name"] for v in payload["items"]], "text": "Got " + payload["text"], "rule": "output"}
        assert json.loads(collect(queue.client, output[0], 1)[0]["Body"]) == expected
        assert json.loads(collect(queue.client, secondary[0], 1)[0]["Body"]) == expected["names"]
        if scheduler:
            def job_receipt():
                return next((row["destination_message_id"] for row in history(current.endpoint)
                             if row["target_arn"] == job_arn and row["outcome"] == "delivered"), None)

            run_id = eventual(job_receipt)
            report = eventual(lambda: (record if (record := http(f"{worker_endpoint}/v1/runs/{run_id}",
                                                                   token=token))["finished_at_ms"] else None))
            assert report["exit_code"] == 0 and json.loads(report["stdout"]) == expected, report
        assert events.describe_archive(ArchiveName="local")["EventCount"] == 1
        assert events.describe_archive(ArchiveName="empty")["EventCount"] == 0
        assert not queue.client.receive_message(QueueUrl=forbidden[0], WaitTimeSeconds=1).get("Messages")

        events.start_replay(ReplayName="filtered", EventSourceArn=archive,
                            EventStartTime=when - timedelta(seconds=5), EventEndTime=when + timedelta(seconds=5),
                            Destination={"Arn": bus_arn("middle"), "FilterArns": [filtered]})
        current.kill()
        successor = leader([node for node in nodes if node is not current])
        events = successor.client
        eventual(lambda: events.describe_replay(ReplayName="filtered")["State"] == "COMPLETED")
        assert events.list_replays(State="COMPLETED")["Replays"][0]["ReplayName"] == "filtered"
        assert events.list_replays(EventSourceArn=archive)["Replays"][0]["ReplayName"] == "filtered"
        assert error_code(lambda: events.list_replays(State="COMPLETED", EventSourceArn=archive)) == "ValidationException"
        assert error_code(lambda: events.list_replays(State="completed")) == "ValidationException"
        assert json.loads(collect(queue.client, output[0], 1)[0]["Body"]) == expected
        assert not queue.client.receive_message(QueueUrl=secondary[0], WaitTimeSeconds=1).get("Messages")
        assert events.describe_archive(ArchiveName="local")["EventCount"] == 1

        backup = folder / "archives.sqlite"
        successor.backup(backup)
        restored = Node(candidate, folder, config_file, "restored", used_ports=used)
        cleanup.callback(restored.kill)
        restored.restore(backup)
        restored.start()
        assert restored.client.describe_replay(ReplayName="filtered")["State"] == "COMPLETED"
        assert restored.client.describe_archive(ArchiveName="local")["EventCount"] == 1
        restored.client.delete_archive(ArchiveName="empty")
        assert error_code(lambda: restored.client.describe_archive(ArchiveName="empty")) == "ResourceNotFoundException"
        print("PASS portable targets, scoped ingest, archive and selective replay through failover and restore", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--queue-binary", required=True, type=Path)
    parser.add_argument("--scheduler-binary", type=Path)
    with TemporaryDirectory(prefix="weeny-portable-") as folder:
        run(parser.parse_args(), Path(folder))
