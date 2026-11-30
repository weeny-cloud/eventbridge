"""Run a common EventBridge Rules/SQS SDK contract on supplied disposable queues."""

import argparse
import json
from time import monotonic, sleep
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


SDK_CONFIG = Config(retries={"total_max_attempts": 1}, connect_timeout=2, read_timeout=8)


def publish(events, source, details, bus=None):
    entries = [{"Source": source, "DetailType": "Invoice paid", "Detail": json.dumps(detail)}
               for detail in details]
    if bus:
        for entry in entries:
            entry["EventBusName"] = bus
    return events.put_events(Entries=entries)


def collect(sqs, url, count, timeout=25):
    messages = []
    until = monotonic() + timeout
    while len(messages) < count and monotonic() < until:
        response = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1, MaxNumberOfMessages=10,
                                       MessageAttributeNames=["All"], MessageSystemAttributeNames=["All"])
        for message in response.get("Messages", []):
            messages.append(message)
            sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
    assert len(messages) == count, f"expected {count} from {url}, saw {len(messages)}"
    return messages


def absent(sqs, url, seconds=2):
    until = monotonic() + seconds
    while monotonic() < until:
        messages = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1, MessageAttributeNames=["All"])
        assert not messages.get("Messages"), f"unexpected messages: {messages.get('Messages')}"


def error_code(fn):
    try:
        fn()
    except ClientError as error:
        return error.response["Error"]["Code"]
    raise AssertionError("Expected a service error")


def run(events, sqs, standard, fifo=None, *, weeny=False, propagation=0):
    standard_url, standard_arn = standard
    suffix = uuid4().hex[:12]
    bus = f"weeny-contract-{suffix}"
    name = f"weeny-rule-{suffix}"
    source = f"example.invoice.{suffix}"
    tags = [{"Key": "Project", "Value": "before"}]
    pattern = json.dumps({
        "source": [source],
        "detail-type": [{"prefix": {"equals-ignore-case": "INVOICE "}}],
        "detail": {"invoice": {"status": ["paid"], "amount": [{"numeric": [">=", 10]}]}},
    })
    bus_created = False
    rule_created = False
    default_created = False
    try:
        assert events.describe_event_bus()["Name"] == "default"
        bus_arn = events.create_event_bus(Name=bus, Description="before", Tags=tags)["EventBusArn"]
        bus_created = True
        assert events.describe_event_bus(Name=bus_arn)["Arn"] == bus_arn
        assert events.update_event_bus(Name=bus, Description="after")["Description"] == "after"
        assert events.describe_event_bus(Name=bus)["Description"] == "after"
        assert [v["Name"] for v in events.list_event_buses(NamePrefix=bus)["EventBuses"]] == [bus]
        assert events.list_tags_for_resource(ResourceARN=bus_arn)["Tags"] == tags

        rule_arn = events.put_rule(Name=name, EventBusName=bus, EventPattern=pattern, Tags=tags)["RuleArn"]
        rule_created = True
        events.put_rule(Name=name, EventBusName=bus, EventPattern=pattern,
                        Tags=[{"Key": "Project", "Value": "ignored"}])
        assert events.describe_rule(Name=name, EventBusName=bus)["State"] == "ENABLED"
        assert events.list_tags_for_resource(ResourceARN=rule_arn)["Tags"] == tags
        events.tag_resource(ResourceARN=rule_arn, Tags=[{"Key": "Project", "Value": "after"}])
        assert events.list_tags_for_resource(ResourceARN=rule_arn)["Tags"] == [{"Key": "Project", "Value": "after"}]
        events.untag_resource(ResourceARN=rule_arn, TagKeys=["Project"])
        assert not events.list_tags_for_resource(ResourceARN=rule_arn).get("Tags")
        assert [r["Name"] for r in events.list_rules(EventBusName=bus)["Rules"]] == [name]
        print("PASS bus, rule and tag lifecycle", flush=True)

        targets = [{"Id": "standard", "Arn": standard_arn}]
        if fifo:
            targets.append({"Id": "fifo", "Arn": fifo[1], "SqsParameters": {"MessageGroupId": "invoices"}})
        reply = events.put_targets(Rule=name, EventBusName=bus, Targets=targets)
        assert reply["FailedEntryCount"] == 0, reply
        first = events.list_targets_by_rule(Rule=name, EventBusName=bus, Limit=1)
        actual = first["Targets"]
        if fifo:
            actual += events.list_targets_by_rule(Rule=name, EventBusName=bus, Limit=1,
                                                  NextToken=first["NextToken"])["Targets"]
        assert {t["Id"]: t["Arn"] for t in actual} == {t["Id"]: t["Arn"] for t in targets}
        assert events.list_rule_names_by_target(TargetArn=standard_arn, EventBusName=bus)["RuleNames"] == [name]
        print("PASS target setup, listing and pagination", flush=True)
        if weeny:
            assert error_code(lambda: events.put_events(Entries=[{"Source": source}])) == "ValidationException"
            bad = events.put_targets(Rule=name, EventBusName=bus, Targets=[
                {"Id": "unsupported", "Arn": "arn:aws:lambda:us-east-1:000000000000:function:test"},
                {"Id": "bad-options", "Arn": standard_arn, "Input": "{}", "InputPath": "$.detail"}
            ])
            assert bad["FailedEntryCount"] == 2 and {v["TargetId"] for v in bad["FailedEntries"]} == {"unsupported", "bad-options"}
            assert error_code(lambda: events.put_rule(Name=name, EventBusName=bus,
                              EventPattern='{"source":[{"unsupported":"x"}]}')) == "InvalidEventPatternException"

        wait = lambda: sleep(propagation)
        wait()
        good = {"invoice": {"id": suffix, "status": "paid", "amount": 42}, "ids": [suffix]}
        nonmatch = {"invoice": {"id": suffix, "status": "paid", "amount": 3}}
        reply = events.put_events(Entries=[
            {"Source": source, "DetailType": "Invoice paid", "Detail": json.dumps(good), "EventBusName": bus_arn},
            {"Source": source, "DetailType": "Invoice paid", "Detail": "{malformed", "EventBusName": bus},
            {"Source": source, "DetailType": "Invoice paid", "Detail": json.dumps(nonmatch), "EventBusName": bus},
        ])
        outcomes = reply["Entries"]
        assert reply["FailedEntryCount"] == 1 and len(outcomes) == 3, reply
        assert outcomes[0]["EventId"] and outcomes[1]["ErrorCode"] == "MalformedDetail" and outcomes[2]["EventId"], reply
        event_id = outcomes[0]["EventId"]
        msg = collect(sqs, standard_url, 1)[0]
        envelope = json.loads(msg["Body"])
        assert envelope["id"] == event_id and envelope["source"] == source and envelope["detail"] == good, envelope
        for key in ("version", "account", "time", "region", "resources"):
            assert key in envelope, envelope
        assert events.test_event_pattern(EventPattern=pattern, Event=json.dumps(envelope))["Result"]
        sample = dict(envelope, detail={"ip": "192.0.2.15", "name": "invoice-42.json"})
        for field, term, expected in [
            ("ip", {"cidr": "192.0.2.0/24"}, True),
            ("ip", {"cidr": "2001:db8::/32"}, False),
            ("name", {"wildcard": "invoice-*.json"}, True),
            ("name", {"anything-but": {"suffix": [".json", ".txt"]}}, False),
        ]:
            result = events.test_event_pattern(Event=json.dumps(sample), EventPattern=json.dumps(
                {"detail": {field: [term]}}))
            assert result["Result"] == expected, (term, result)
        if weeny:
            attrs = msg["MessageAttributes"]
            assert attrs["WeenyEventId"]["StringValue"] == event_id
            assert len(attrs["WeenyDeliveryId"]["StringValue"]) == 64
        if fifo:
            msg = collect(sqs, fifo[0], 1)[0]
            assert json.loads(msg["Body"])["id"] == event_id and msg["Attributes"]["MessageGroupId"] == "invoices"
        print("PASS mixed batch, nested matching, and SQS envelope" + (" with FIFO" if fifo else ""), flush=True)

        events.disable_rule(Name=name, EventBusName=bus)
        assert events.describe_rule(Name=name, EventBusName=bus)["State"] == "DISABLED"
        wait()
        assert publish(events, source, [good], bus)["FailedEntryCount"] == 0
        absent(sqs, standard_url)
        events.enable_rule(Name=name, EventBusName=bus)
        targets[0]["InputPath"] = "$.detail.ids[0]"
        assert events.put_targets(Rule=name, EventBusName=bus, Targets=targets[:1])["FailedEntryCount"] == 0
        wait()
        assert publish(events, source, [good], bus)["FailedEntryCount"] == 0
        assert json.loads(collect(sqs, standard_url, 1)[0]["Body"]) == suffix
        if fifo:
            collect(sqs, fifo[0], 1)
            if weeny:
                targets[1]["SqsParameters"]["MessageGroupId"] = "$.detail.invoice.id"
                assert events.put_targets(Rule=name, EventBusName=bus, Targets=targets[1:])["FailedEntryCount"] == 0
                assert publish(events, source, [good], bus)["FailedEntryCount"] == 0
                assert collect(sqs, fifo[0], 1)[0]["Attributes"]["MessageGroupId"] == suffix
                collect(sqs, standard_url, 1)
        print("PASS disable, enable, target update and InputPath", flush=True)

        events.put_rule(Name=name, EventPattern=pattern)
        default_created = True
        assert events.put_targets(Rule=name, Targets=[{"Id": "standard", "Arn": standard_arn, "Input": json.dumps(good)}])["FailedEntryCount"] == 0
        wait()
        assert publish(events, source, [good])["FailedEntryCount"] == 0
        assert json.loads(collect(sqs, standard_url, 1)[0]["Body"]) == good
        print("PASS default-bus routing and constant input", flush=True)
    finally:
        if default_created:
            events.remove_targets(Rule=name, Ids=["standard"])
            events.delete_rule(Name=name)
        if rule_created:
            events.remove_targets(Rule=name, EventBusName=bus, Ids=["standard", "fifo"] if fifo else ["standard"])
            events.delete_rule(Name=name, EventBusName=bus)
        if bus_created:
            events.delete_event_bus(Name=bus)
    print("PASS removal of targets, rules and named bus", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--profile", help="explicitly authorized AWS test profile")
    mode.add_argument("--events-endpoint")
    parser.add_argument("--sqs-endpoint")
    parser.add_argument("--region", required=True)
    parser.add_argument("--standard-url", required=True)
    parser.add_argument("--fifo-url")
    parser.add_argument("--weeny", action="store_true")
    parser.add_argument("--propagation-seconds", type=float, default=0)
    args = parser.parse_args()
    if bool(args.sqs_endpoint) != bool(args.events_endpoint):
        parser.error("pass both local endpoints, or a disposable AWS profile")
    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    events = session.client("events", config=SDK_CONFIG, endpoint_url=args.events_endpoint)
    sqs = session.client("sqs", config=SDK_CONFIG, endpoint_url=args.sqs_endpoint)

    def queue(url):
        return url, sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    run(events, sqs, queue(args.standard_url), queue(args.fifo_url) if args.fifo_url else None,
        weeny=args.weeny, propagation=args.propagation_seconds)


if __name__ == "__main__":
    main()
