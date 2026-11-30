"""Run the packaged invoice producer and supervisor command against real local destinations."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from contract import collect
from fixture import ACCESS, QUEUE_ACCESS, QUEUE_SECRET, SECRET, Process, Queue, Receiver, eventual, history, http


def smoke(eventbridge, queue_binary, folder):
    source = Path(__file__).resolve().parents[1] / "packaging" / "recipe"
    app = folder / "app"
    shutil.copytree(source, app)
    shutil.copy2(eventbridge, app / "weeny-eventbridge")
    data = folder / "state"
    data.mkdir(mode=0o700)
    queue = Queue(queue_binary, folder)
    receiver = Receiver(folder)
    service = Process()
    with ExitStack() as clean:
        clean.callback(queue.kill)
        clean.callback(receiver.stop)
        clean.callback(service.kill)
        queue.start()
        queue_url, _ = queue.create("invoice-receipts")
        receiver.start()
        env = {**os.environ, "WEENY_DATA_DIR": str(data), "EVENTS_ACCESS_KEY": ACCESS, "EVENTS_SECRET_KEY": SECRET,
               "QUEUE_ACCESS_KEY": QUEUE_ACCESS, "QUEUE_SECRET_KEY": QUEUE_SECRET,
               "RECEIPT_QUEUE_URL": queue_url, "REPORTING_URL": receiver.url, "REPORTING_TOKEN": "isolated-receiver",
               "EVENTS_OUTBOUND_CA_FILE": str(receiver.ca)}
        start = ["sh", "-c", 'cd "$1" && exec sh start.sh', "sh", str(app)]
        log = folder / "invoice-events.log"
        service.launch(start, log, env)
        endpoint = "http://127.0.0.1:8700"

        def ready():
            if service.process.poll() is not None:
                raise RuntimeError(log.read_text())
            return http(f"{endpoint}/readyz")

        eventual(ready, 15)
        for args in (["install-rule"], ["publish", "--invoice-id", "invoice-100"]):
            result = subprocess.check_output([sys.executable, "workflow.py", *args], cwd=app, env=env, timeout=15)
        event_id = json.loads(result)["event_id"]
        message, = collect(queue.client, queue_url, 1)
        assert json.loads(message["Body"])["detail"]["invoice"]["id"] == "invoice-100"
        seen = eventual(lambda: receiver.arrivals)[0]
        assert seen[1] == event_id and seen[0]["detail"]["invoice"]["id"] == "invoice-100"
        attempts = eventual(lambda: (rows if len(rows := history(endpoint, event_id)) == 2
                                     and all(row["outcome"] == "delivered" for row in rows) else None))
        assert {row["target_id"] for row in attempts} == {"receipt", "reporting"}
        print("PASS packaged invoice example, SQS receipt, HTTPS reporting, and signed history")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--queue-binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="weeny-eventbridge-recipe-") as folder:
        smoke(args.binary.resolve(), args.queue_binary.resolve(), Path(folder))


if __name__ == "__main__":
    main()
