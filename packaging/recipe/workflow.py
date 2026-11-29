"""Configure the invoice example and publish through the regular AWS SDK."""

import argparse
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4


REGION = os.environ.get("EVENTS_REGION", "us-east-1")
ACCOUNT = os.environ.get("EVENTS_ACCOUNT", "000000000000")
SOURCE = "example.billing"
RULE = "invoice-paid"


def queue_arn():
    account, name = urlsplit(os.environ["RECEIPT_QUEUE_URL"]).path.strip("/").split("/")
    return f"arn:aws:sqs:{REGION}:{account}:{name}"


def reporting_arn():
    return f"arn:weeny:events:{REGION}:{ACCOUNT}:https/reporting"


def write_config(where):
    arn = queue_arn()
    settings = {
        "region": REGION,
        "account_id": ACCOUNT,
        "principals": {
            os.environ["EVENTS_ACCESS_KEY"]: {
                "secret_key": os.environ["EVENTS_SECRET_KEY"],
                "targets": [arn, reporting_arn()],
            },
        },
        "queues": {
            arn: {
                "url": os.environ["RECEIPT_QUEUE_URL"],
                "credentials": {
                    "access_key": os.environ["QUEUE_ACCESS_KEY"],
                    "secret_key": os.environ["QUEUE_SECRET_KEY"],
                },
            },
        },
        "https_targets": {reporting_arn(): {
            "url": os.environ["REPORTING_URL"],
            "bearer_token": os.environ.get("REPORTING_TOKEN"),
        }},
    }
    if ca_file := os.environ.get("EVENTS_OUTBOUND_CA_FILE"):
        settings["outbound_ca_file"] = ca_file
    staged = where.with_name(where.name + ".tmp")
    with open(staged, "w", opener=private_file) as output:
        json.dump(settings, output)
    staged.replace(where)


def private_file(path, flags):
    return os.open(path, flags, mode=0o600)


def events_client():
    import boto3

    return boto3.client(
        "events", endpoint_url=os.environ.get("EVENTS_ENDPOINT", "http://127.0.0.1:8700"), region_name=REGION,
        aws_access_key_id=os.environ["EVENTS_ACCESS_KEY"], aws_secret_access_key=os.environ["EVENTS_SECRET_KEY"],
    )


def install_rule():
    events = events_client()
    pattern = {
        "source": [SOURCE], "detail-type": ["Invoice paid"],
        "detail": {"invoice": {"status": ["paid"]}},
    }
    rule = events.put_rule(Name=RULE, EventPattern=json.dumps(pattern))
    reply = events.put_targets(Rule=RULE, Targets=[
        {"Id": "receipt", "Arn": queue_arn()},
        {"Id": "reporting", "Arn": reporting_arn()},
    ])
    if reply["FailedEntryCount"]:
        raise RuntimeError(reply["FailedEntries"])
    print(rule["RuleArn"])


def publish(invoice):
    reply = events_client().put_events(Entries=[{
        "Source": SOURCE, "DetailType": "Invoice paid",
        "Detail": json.dumps({"invoice": {"id": invoice, "status": "paid", "total_pence": 4200}}),
    }])
    if reply["FailedEntryCount"]:
        raise RuntimeError(reply["Entries"])
    print(json.dumps({"invoice_id": invoice, "event_id": reply["Entries"][0]["EventId"]}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    config = sub.add_parser("config")
    config.add_argument("output", type=Path)
    sub.add_parser("install-rule")
    producer = sub.add_parser("publish")
    producer.add_argument("--invoice-id", default=f"invoice-{uuid4().hex[:10]}")
    args = parser.parse_args()
    if args.command == "config":
        write_config(args.output)
    elif args.command == "install-rule":
        install_rule()
    else:
        publish(args.invoice_id)


if __name__ == "__main__":
    main()
