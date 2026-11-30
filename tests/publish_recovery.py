"""Exercise grouped PutEvents across a version change, leader loss and a fresh rollback."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError, ReadTimeoutError

from fixture import Node, Queue, http, initialize, leader, settings


def put(node, case, padding=0):
    def entry(slot):
        detail = {"case": case, "slot": slot, "padding": "x" * padding}
        return {"Source": "group.proof", "DetailType": "Proof", "Detail": json.dumps(detail)}

    result = node.client.put_events(Entries=[entry(0), {"Detail": "{"}, entry(2)])
    first, invalid, last = result["Entries"]
    assert result["FailedEntryCount"] == 1 and invalid["ErrorCode"], result
    return [(first["EventId"], case, 0, padding), (last["EventId"], case, 2, padding)]


def verify(node, accepted):
    assert len(accepted) == len({record[0] for record in accepted})
    for event_id, case, slot, padding in accepted:
        record = http(f"{node.endpoint}/events/{event_id}", signed=True)
        assert record["event"]["id"] == event_id and record["event"]["detail"] == {
            "case": case, "slot": slot, "padding": "x" * padding,
        }


def run(binary, previous, directory):
    config = directory / "config.json"
    config.write_text(json.dumps(settings(Queue(None, directory))))
    with ExitStack() as stack:
        voters = [Node(previous, directory, config, f"voter-{n}", n, snapshot_interval=20000)
                  for n in range(1, 4)]
        for node in voters:
            stack.callback(node.kill)
            node.start()
        old = initialize(voters)
        accepted = put(old, "before-upgrade")
        for node in voters:
            node.kill()
        for node in voters:
            node.binary = str(binary)
            node.start()
        current = leader(voters)
        verify(current, accepted)
        # A request above the group byte cap still follows the same public contract.
        accepted.extend(put(current, "large", 150_000))
        with ThreadPoolExecutor(max_workers=24) as pool:
            futures = [pool.submit(put, current, n) for n in range(120)]
            completed = 0
            interrupted = 0
            for future in as_completed(futures):
                try:
                    accepted.extend(future.result())
                except (ConnectionClosedError, EndpointConnectionError, ReadTimeoutError):
                    if completed < 40:
                        raise
                    interrupted += 1
                    continue
                except ClientError as error:
                    if completed < 40 or error.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                        raise
                    interrupted += 1
                    continue
                completed += 1
                if completed == 40:
                    current.kill()
            assert interrupted, "leader stopped after all requests had already finished"
        successor = leader([node for node in voters if node is not current])
        verify(successor, accepted)
        with sqlite3.connect(f"file:{successor.data}/eventbridge.sqlite?mode=ro", uri=True) as db:
            groups, = db.execute(
                "SELECT count(*) FROM raft_log WHERE "
                "json_type(CAST(entry AS TEXT), '$.payload.Normal.PublishGroupAwsV2')='array' "
                "OR json_type(CAST(entry AS TEXT), '$.payload.Normal.PublishGroupAws')='array' "
                "OR json_type(CAST(entry AS TEXT), '$.payload.Normal.PublishGroup')='array'"
            ).fetchone()
        assert groups, "fixture did not write a grouped log entry"
        backup = directory / "after-failover.sqlite"
        successor.backup(backup)
        for node in voters:
            node.kill()
        rolled_back = Node(previous, directory, config, "restored")
        stack.callback(rolled_back.kill)
        rolled_back.restore(backup)
        rolled_back.start()
        verify(rolled_back, accepted)
        print(f"PASS {groups} grouped entries, {len(accepted)} acknowledged IDs across election "
              f"and fresh rollback, {interrupted} interrupted requests", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="weeny-publish-proof-") as folder:
        run(args.binary.resolve(), args.previous.resolve(), Path(folder))
