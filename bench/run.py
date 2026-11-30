"""Reproduce an EventBridge versus JetStream trial inside one isolated Linux host."""

import argparse
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import socket
import sys
import threading
from time import monotonic, time_ns
from uuid import uuid4

import nats
from nats.errors import Error as NatsError, TimeoutError as NatsTimeout
from nats.js.api import AckPolicy, ConsumerConfig, StorageType, StreamConfig

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))

from contract import publish
from fixture import (ACCOUNT, REGION, Node, Process, Queue, Receiver, eventual, free_port, history,
                     https_arn, initialize, leader, settings)
from jetstream_adapter import SOURCE, STREAM, SUBJECT
from recovery import setup_rule


class NatsNode(Process):
    def __init__(self, binary, path, name, used_ports):
        self.binary = binary
        self.path = path / name
        self.path.mkdir()
        self.name = name
        self.log = self.path / "nats.log"

        def port():
            candidate = free_port()
            while candidate in used_ports:
                candidate = free_port()
            used_ports.add(candidate)
            return candidate

        self.port, self.route = port(), port()
        self.endpoint = f"nats://127.0.0.1:{self.port}"

    def start(self, nodes):
        routes = ", ".join(f'nats://127.0.0.1:{node.route}' for node in nodes if node is not self)
        config = self.path / "nats.conf"
        config.write_text(f"""
server_name: {self.name}
listen: 127.0.0.1:{self.port}
jetstream {{ store_dir: "{self.path}/store", sync_interval: always }}
cluster {{ name: invoice, listen: 127.0.0.1:{self.route}, routes: [{routes}] }}
""")
        self.launch([self.binary, "-c", config], self.log)


class CpuMemory:
    def __init__(self, services):
        self.services = services
        self.start_times = {}
        self.last_ticks = {}
        self.peak_rss = 0
        self.clock_ticks = os.sysconf("SC_CLK_TCK")
        self.page_size = os.sysconf("SC_PAGE_SIZE")
        self.lock = threading.Lock()
        self.stop = threading.Event()

    def stat(self, pid):
        try:
            raw = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            return int(raw[11]) + int(raw[12]), max(0, int(raw[21])) * self.page_size
        except (FileNotFoundError, ProcessLookupError):
            return None

    def record(self, first=False):
        with self.lock:
            rss = 0
            for service in self.services:
                pid = service.process.pid
                result = self.stat(pid)
                if result is None:
                    continue
                ticks, memory = result
                if first:
                    self.start_times[pid] = ticks
                self.last_ticks[pid] = ticks
                rss += memory
            self.peak_rss = max(self.peak_rss, rss)

    def sample(self):
        while not self.stop.wait(.02):
            self.record()

    def __enter__(self):
        self.record(first=True)
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.record()

    @property
    def cpu_seconds(self):
        return sum(v - self.start_times.get(pid, 0) for pid, v in self.last_ticks.items()) / self.clock_ticks


class ReceiptObserver:
    def __init__(self, queue, queue_url):
        self.queue = queue
        self.queue_url = queue_url
        self.arrivals = []
        self.stop = threading.Event()

    def observe(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(self.receive) for _ in range(2)]
            for future in futures:
                future.result()

    def receive(self):
        while not self.stop.is_set():
            result = self.queue.client.receive_message(
                QueueUrl=self.queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                MessageAttributeNames=["All"], MessageSystemAttributeNames=["SentTimestamp"])
            time = time_ns()
            messages = result.get("Messages", [])
            if not messages:
                continue
            for msg in messages:
                event = json.loads(msg["Body"])
                attrs = msg["MessageAttributes"]
                self.arrivals.append((event, event["id"], attrs["WeenyDeliveryId"]["StringValue"], time))
            self.queue.client.delete_message_batch(QueueUrl=self.queue_url, Entries=[
                {"Id": str(n), "ReceiptHandle": m["ReceiptHandle"]} for n, m in enumerate(messages)])

    def __enter__(self):
        self.thread = threading.Thread(target=self.observe, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(4)


class Weeny:
    def __init__(self, args, fixture, service, destination, stack):
        path = fixture / "config.json"
        path.write_text(json.dumps(settings(service, destination)))
        self.members = [Node(args.eventbridge, fixture, path, f"weeny-{n}", n, snapshot_interval=20_000,
                             delivery_concurrency=args.per_destination * 2) for n in range(1, 4)]
        for member in self.members:
            stack.callback(member.kill)
            member.start()
        self.current = initialize(self.members)
        arn = next(iter(service.queues))
        setup_rule(self.current.client, "invoice-paid", SOURCE, [
            {"Id": "receipt", "Arn": arn}, {"Id": "reporting", "Arn": https_arn("reporting")},
        ])
        self.services = self.members

    async def push(self, batch):
        result = await asyncio.to_thread(publish, self.current.client, SOURCE, batch)
        return [(item.get("EventId"), item.get("ErrorCode")) for item in result["Entries"]]

    async def fail(self):
        killed = self.current
        killed.kill()
        self.current = await asyncio.to_thread(leader, [node for node in self.members if node is not killed])
        return killed.node_id, self.current.node_id

    async def settled(self, expected):
        rows = await asyncio.to_thread(history, self.current.endpoint)
        return len(rows) == 2 * expected and all(row["outcome"] == "delivered" for row in rows)


class NativeConsumer:
    def __init__(self):
        self.arrivals = []

    async def start(self, js, name, subject):
        await js.add_consumer(STREAM, config=ConsumerConfig(
            durable_name=name, ack_policy=AckPolicy.EXPLICIT, ack_wait=15,
            num_replicas=3, max_ack_pending=128, filter_subject=subject))
        self.subscription = await js.pull_subscribe(subject, durable=name, stream=STREAM)
        self.task = asyncio.create_task(self.receive())

    async def receive(self):
        while True:
            try:
                messages = await self.subscription.fetch(batch=64, timeout=.1)
            except NatsTimeout:
                continue
            when = time_ns()
            for message in messages:
                event = json.loads(message.data)
                self.arrivals.append((event, event["id"], message.metadata.sequence.stream, when))
            await asyncio.gather(*(message.ack_sync(timeout=3) for message in messages))

    async def close(self):
        self.task.cancel()
        with suppress(asyncio.CancelledError):
            await self.task


class JetStream:

    def __init__(self, args, path, queue, destination, stack):
        used_ports = {queue.port, destination.port} if queue else set()
        self.members = [NatsNode(args.nats_server, path, f"nats-{n}", used_ports) for n in range(1, 4)]
        for node in self.members:
            stack.callback(node.kill)
            node.start(self.members)
        self.servers = [node.endpoint for node in self.members]
        self.path = path
        self.native = args.backend == "jetstream-native"
        self.expected = args.events
        self.targets = () if self.native and args.unmatched else ("receipt", "reporting")
        self.observers = {name: NativeConsumer() for name in self.targets} if self.native else {}
        self.services = list(self.members)
        if not self.native:
            self.adapter = Process()
            stack.callback(self.adapter.kill)
            self.services.append(self.adapter)
            self.adapter_args = [
                sys.executable, str(Path(__file__).with_name("jetstream_adapter.py")),
                "--servers", ",".join(self.servers), "--sqs-endpoint", queue.endpoint,
                "--queue", next(iter(queue.queues.values()))["url"], "--https", destination.url,
                "--concurrency", str(args.per_destination), "--ca", str(destination.ca),
                "--ready", str(path / "adapter-ready"),
            ]
            if args.jetstream_pipeline:
                self.adapter_args.append("--pipeline")

    async def start(self):
        def listening(node):
            if node.process.poll() is not None:
                raise RuntimeError(f"{node.name} exited during startup:\n{node.log.read_text()}")
            with socket.create_connection(("127.0.0.1", node.port), timeout=.2):
                return True

        async def connection_error(error):
            with (self.path / "nats-client.log").open("a") as log:
                print(error, file=log)

        for node in self.members:
            try:
                await asyncio.to_thread(eventual, lambda: listening(node), 10)
            except AssertionError as error:
                raise RuntimeError(f"{node.name} failed to listen:\n{node.log.read_text()}") from error
        self.nc = await nats.connect(self.servers, connect_timeout=1, reconnect_time_wait=.2,
                                     max_reconnect_attempts=-1, error_cb=connection_error)
        self.js = self.nc.jetstream(timeout=2)
        for trial in range(30):
            try:
                await self.js.add_stream(config=StreamConfig(name=STREAM, subjects=[f"{SUBJECT}.*" if self.native else SUBJECT],
                                                              storage=StorageType.FILE, num_replicas=3))
                break
            except NatsError:
                if trial == 29:
                    raise
                await asyncio.sleep(.3)
        if self.native:
            for name, observer in self.observers.items():
                await observer.start(self.js, name, f"{SUBJECT}.paid")
        else:
            self.adapter.launch(self.adapter_args, self.path / "adapter.log")
            await asyncio.to_thread(eventual, (self.path / "adapter-ready").is_file, 20)

    async def close(self):
        try:
            for observer in self.observers.values():
                await observer.close()
        finally:
            await self.nc.close()

    async def push(self, batch):
        async def one(detail):
            event_id = str(uuid4())
            event = {"version":"0", "id":event_id, "source":SOURCE, "detail-type":"Invoice paid",
                     "account":ACCOUNT, "region":REGION, "resources":[], "detail":detail,
                     "time":datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")}
            subject = SUBJECT
            if self.native:
                subject += ".paid" if detail["paid"] else ".unmatched"
            await self.js.publish(subject, json.dumps(event, separators=(",", ":"), sort_keys=True).encode(),
                                  timeout=5)
            return event_id, None
        results = await asyncio.gather(*(one(detail) for detail in batch), return_exceptions=True)
        return [(None, str(result)) if isinstance(result, Exception) else result for result in results]

    async def fail(self):
        before = (await self.js.stream_info(STREAM)).cluster.leader
        next(node for node in self.members if node.name == before).kill()
        until = monotonic() + 25
        while monotonic() < until:
            with suppress(NatsError):
                after = (await self.js.stream_info(STREAM)).cluster.leader
                if after and after != before:
                    return before, after
            await asyncio.sleep(.1)
        raise RuntimeError("JetStream did not elect a replacement stream leader")

    async def settled(self, expected):
        for target in self.targets:
            if self.native and self.observers[target].task.done():
                self.observers[target].task.result()
            info = await self.js.consumer_info(STREAM, target)
            if info.num_pending or info.num_ack_pending:
                return False
            if self.native and info.ack_floor.consumer_seq != expected:
                return False
        return not self.native or (await self.js.stream_info(STREAM)).state.messages == self.expected


def p99(values):
    return round(sorted(values)[math.ceil(len(values) * .99) - 1], 3) if values else None


def summarize(log, arrivals, started, finished, measurements, fault, settled):
    accepted = {event["id"]: event for event in log if event.get("id")}
    wanted = {ident for ident, event in accepted.items() if event["paid"]}

    def observed(arrivals):
        counts = Counter()
        first = {}
        for _, event_id, _, when in arrivals:
            counts[event_id] += 1
            first[event_id] = min(first.get(event_id, when), when)
        return {"p99_publish_to_observed_ms": p99([(first[event_id] - accepted[event_id]["called_ns"]) / 1e6
                                                   for event_id in wanted & first.keys()]),
                "observed": len(wanted & counts.keys()), "missing": sorted(wanted - counts.keys()),
                "duplicates": sum(max(0, counts[event_id] - 1) for event_id in wanted),
                "unexpected": sorted(counts.keys() - wanted)}
    final_times = [event["ack_ns"] for event in log]
    final_times.extend(when for observations in arrivals.values()
                       for _, ident, _, when in observations if ident in wanted)
    last = max(final_times, default=finished) if settled else finished
    duration = (last - started) / 1e9
    measured = (finished - started) / 1e9
    return {
        "accepted": len(accepted), "failed_entries": len(log) - len(accepted), "matched": len(wanted),
        "elapsed_s": round(duration, 3), "measured_s": round(measured, 3),
        "accepted_per_s_including_drain": round(len(accepted) / duration, 1),
        "p99_publish_ack_ms": p99([(event["ack_ns"] - event["called_ns"]) / 1e6 for event in accepted.values()]),
        "p99_scheduled_to_ack_ms": p99([(event["ack_ns"] - event["due_ns"]) / 1e6 for event in accepted.values()]),
        **{name: observed(entries) for name, entries in arrivals.items()}, "fault": fault,
        "cpu_seconds": round(measurements.cpu_seconds, 3),
        "cpu_avg_cores": round(measurements.cpu_seconds / measured, 3),
        "peak_aggregate_rss_mib": round(measurements.peak_rss / (1024 ** 2), 2),
    }


async def trial(args, fixture):
    facts = None
    native = args.backend == "jetstream-native"
    with ExitStack() as stack:
        if native:
            queue = receiver = None
        else:
            queue = Queue(args.queue, fixture)
            receiver = Receiver(fixture, backlog=args.receiver_backlog, keep_alive=args.https_keep_alive)
            stack.callback(queue.kill)
            stack.callback(receiver.stop)
            queue.start()
            queue_url, _ = queue.create("receipts")
        if args.backend == "weeny":
            broker = Weeny(args, fixture, queue, receiver, stack)
        else:
            broker = JetStream(args, fixture, queue, receiver, stack)
            await broker.start()
        if native:
            arrivals = {name: observer.arrivals for name, observer in broker.observers.items()}
            services = broker.services
        else:
            if not args.fault:
                receiver.start()
            receipts = stack.enter_context(ReceiptObserver(queue, queue_url))
            arrivals = {"sqs": receipts.arrivals, "https": receiver.arrivals}
            services = [*broker.services, queue]

        details = [{"case": f"case-{n}", "paid": not args.unmatched and n % 10 != 9, "padding": "x" * args.padding}
                   for n in range(args.events)]
        batches = [details[n:n + args.batch] for n in range(0, len(details), args.batch)]
        responses = []
        fanout = sum(entry["paid"] for entry in details)
        sem = asyncio.Semaphore(8)

        async def send(batch, offset):
            due = begin + offset * 10**9 // args.rate
            await asyncio.sleep(max(0, (due - time_ns()) / 1e9))
            async with sem:
                called = time_ns()
                try:
                    results = await broker.push(batch)
                except Exception as error:
                    results = [(None, str(error))] * len(batch)
                ack = time_ns()
                responses.extend({"case": detail["case"], "paid": detail["paid"], "called_ns": called,
                                  "due_ns": due, "ack_ns": ack, "id": ident, "error": error}
                                 for detail, (ident, error) in zip(batch, results, strict=True))

        with CpuMemory(services) as metrics:
            begin = time_ns()
            await asyncio.gather(*(send(batch, index * args.batch) for index, batch in enumerate(batches)))
            if args.fault:
                metrics.record()
                before = time_ns()
                killed, successor = await broker.fail()
                leader_ready = time_ns()
                reopen = before + 2 * 10**9
                await asyncio.sleep(max(0, (reopen - time_ns()) / 1e9))
                observed_before_restore = len({arrival[1] for arrival in receipts.arrivals})
                receiver.start()
                restored = time_ns()
                facts = {"killed": killed, "successor": successor, "kill_ns": before,
                         "leader_ready_ns": leader_ready, "https_restored_ns": restored,
                         "sqs_before_https_restored": observed_before_restore}
            until = monotonic() + args.timeout
            settled = False
            while monotonic() < until:
                if all(len({entry[1] for entry in entries}) >= fanout for entries in arrivals.values()):
                    with suppress(NatsError, OSError):
                        if await broker.settled(fanout):
                            settled = True
                            break
                await asyncio.sleep(.05)
            finish = time_ns()
            if facts:
                last = max((entry[3] for entry in receiver.arrivals), default=None)
                facts["https_last_observed_ns"] = last
                facts["kill_to_leader_ready_ms"] = round((leader_ready - before) / 1e6, 3)
                facts["restore_to_last_https_observed_ms"] = round((last - restored) / 1e6, 3) if last else None
        if isinstance(broker, JetStream):
            await broker.close()

    report = summarize(responses, arrivals, begin, finish, metrics, facts, settled)
    payload = {"backend": args.backend, "events": args.events, "offered_per_s": args.rate, "batch": args.batch,
               "padding_bytes": args.padding, "per_destination": args.per_destination, "unmatched_only": args.unmatched,
               "receiver_backlog": args.receiver_backlog, "https_keep_alive": args.https_keep_alive, "settled": settled, "host": platform.uname()._asdict(),
               "summary": report, "publishes": responses,
               "jetstream_pipeline": args.jetstream_pipeline,
               **{f"{name}_arrivals": [entry[1:] for entry in entries] for name, entries in arrivals.items()}}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, separators=(",", ":")) + "\n")
    print(json.dumps({"backend": args.backend, "events": args.events, "settled": settled, **report}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=("weeny", "jetstream", "jetstream-native"))
    parser.add_argument("--eventbridge", type=Path)
    parser.add_argument("--nats-server", type=Path)
    parser.add_argument("--queue", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--events", type=int, default=300)
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--batch", type=int, default=10)
    parser.add_argument("--per-destination", type=int, default=6)
    parser.add_argument("--padding", type=int, default=950)
    parser.add_argument("--timeout", type=int, default=40)
    parser.add_argument("--jetstream-pipeline", action="store_true", help="refill each adapter delivery slot independently")
    parser.add_argument("--fault", action="store_true")
    parser.add_argument("--receiver-backlog", type=int, help="override the TLS fixture listener backlog")
    parser.add_argument("--https-keep-alive", action="store_true", help="use a persistent HTTP/1.1 TLS receiver")
    parser.add_argument("--unmatched", action="store_true", help="isolate publish and rule evaluation with no destination sends")
    args = parser.parse_args()
    if sys.platform != "linux" or not 1 <= args.batch <= 10 or args.rate < 1 or args.events < 1 or not 1 <= args.per_destination <= 128:
        parser.error("use Linux, a positive event count and rate, and a batch size from 1 to 10 and a per-destination limit from 1 to 128")
    if (args.backend == "weeny" and not args.eventbridge) or (args.backend != "weeny" and not args.nats_server):
        parser.error("provide the tested backend executable")
    if args.backend != "jetstream-native" and not args.queue:
        parser.error("provide --queue for trials with SQS and HTTPS")
    if args.backend == "jetstream-native" and args.fault:
        parser.error("--fault needs an HTTPS destination")
    if args.jetstream_pipeline and args.backend != "jetstream":
        parser.error("--jetstream-pipeline needs the jetstream delivery adapter")
    args.fixture.mkdir(parents=True, exist_ok=False)
    asyncio.run(trial(args, args.fixture.resolve()))


if __name__ == "__main__":
    main()
