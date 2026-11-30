"""Disposable Queue, EventBridge and TLS receiver fixtures."""

import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import ssl
import subprocess
import threading
from time import monotonic, sleep, time_ns
from urllib.request import Request, urlopen

import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import BotoCoreError, ClientError

from contract import SDK_CONFIG

REGION = "us-east-1"
ACCOUNT = "000000000000"
ACCESS = "events-test-key"
SECRET = "events-disposable-test-secret"
QUEUE_ACCESS = "queue-test-key"
QUEUE_SECRET = "queue-disposable-test-secret"
TOKEN = "isolated-eventbridge-test-cluster-token"


def free_port(host="127.0.0.1"):
    with socket.socket() as sock:
        sock.bind((host, 0))
        return sock.getsockname()[1]


def distinct_port(used):
    port = free_port()
    while port in used:
        port = free_port()
    used.add(port)
    return port


def url(port):
    return f"http://127.0.0.1:{port}"


def queue_arn(name):
    return f"arn:aws:sqs:{REGION}:{ACCOUNT}:{name}"


def https_arn(name):
    return f"arn:weeny:events:{REGION}:{ACCOUNT}:https/{name}"


def client(service, endpoint, secret=None):
    access, default_secret = (ACCESS, SECRET) if service == "events" else (QUEUE_ACCESS, QUEUE_SECRET)
    return boto3.client(service, endpoint_url=endpoint, region_name=REGION,
                        aws_access_key_id=access, aws_secret_access_key=secret or default_secret,
                        config=SDK_CONFIG)


def eventual(check, timeout=35):
    end = monotonic() + timeout
    last = None
    while monotonic() < end:
        try:
            result = check()
            if result:
                return result
        except (OSError, ClientError, BotoCoreError) as error:
            last = error
        sleep(.1)
    raise AssertionError(f"condition {check.__name__} not met within {timeout} seconds") from last


def http(endpoint, payload=None, *, token=None, signed=False, timeout=10):
    headers = {}
    body = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    if signed:
        request = AWSRequest(method="GET", url=endpoint)
        SigV4Auth(Credentials(ACCESS, SECRET), "events", REGION).add_auth(request)
        headers.update(request.headers.items())
    with urlopen(Request(endpoint, body, headers), timeout=timeout) as response:
        data = response.read()
        return json.loads(data) if data.startswith((b"[", b"{")) else (data.decode() or True)


def history(endpoint, event_id=None):
    query = "limit=100" + (f"&event_id={event_id}" if event_id else "")
    deliveries = []
    while query:
        page = http(f"{endpoint}/deliveries?{query}", signed=True)
        deliveries.extend(page["deliveries"])
        query = query.split("&before=", 1)[0] + f"&before={page['before']}" if page["before"] else ""
    return deliveries


class Process:
    process = None

    def launch(self, args, log, env=None):
        with log.open("ab") as output:
            self.process = subprocess.Popen(args, stdout=output, stderr=subprocess.STDOUT, env=env)

    def kill(self):
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=8)


class Queue(Process):
    def __init__(self, binary, directory, bind="127.0.0.1", advertised="127.0.0.1"):
        self.binary = binary
        self.directory = directory
        self.port = free_port(bind)
        self.bind = bind
        self.endpoint = f"http://{advertised}:{self.port}"
        self.client = client("sqs", url(self.port))
        self.queues = {}

    def start(self):
        self.launch([self.binary, "serve", "--journal", "--data-dir", str(self.directory / "queue"),
                     "--listen", f"{self.bind}:{self.port}", "--public-url", self.endpoint, "--region", REGION],
                    self.directory / "queue.log",
                    env={**os.environ, "WEENY_QUEUE_ACCESS_KEY": QUEUE_ACCESS, "WEENY_QUEUE_SECRET_KEY": QUEUE_SECRET})
        eventual(lambda: self.client.list_queues() is not None, 15)

    def create(self, name):
        fifo = name.endswith(".fifo")
        attributes = {"FifoQueue": "true", "ContentBasedDeduplication": "true"} if fifo else {}
        queue_url = self.client.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
        resolved = self.client.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])
        arn = resolved["Attributes"]["QueueArn"]
        assert arn == queue_arn(name)
        self.queues[arn] = {
            "url": queue_url, "content_based_deduplication": fifo,
            "credentials": {"access_key": QUEUE_ACCESS, "secret_key": QUEUE_SECRET},
        }
        return queue_url, arn


class Receiver:
    def __init__(self, path, bind="127.0.0.1", address="127.0.0.1", *, backlog=None, keep_alive=False):
        self.backlog = backlog
        self.keep_alive = keep_alive
        self.log = path / "https-arrivals.jsonl"
        self.cert = path / "receiver.pem"
        self.key = path / "receiver.key"
        self.ca = path / "receiver-ca.pem"
        ca_key = path / "receiver-ca.key"
        request = path / "receiver.csr"
        extensions = path / "receiver-extensions.cnf"
        extensions.write_text(
            f"basicConstraints=CA:FALSE\nsubjectAltName=IP:{address}\nextendedKeyUsage=serverAuth\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\nauthorityKeyIdentifier=keyid:always\n"
        )
        commands = [
            ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
             "-subj", "/CN=Disposable EventBridge Test CA", "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", ca_key, "-out", self.ca],
            ["req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={address}", "-keyout", self.key,
             "-out", request],
            ["x509", "-req", "-in", request, "-days", "2", "-CA", self.ca, "-CAkey", ca_key,
             "-CAcreateserial", "-extfile", extensions, "-out", self.cert],
        ]
        for command in commands:
            subprocess.run(["openssl", *command], check=True, capture_output=True)
        self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.tls.load_cert_chain(self.cert, self.key)
        self.bind = bind
        self.port = free_port(bind)
        self.url = f"https://{address}:{self.port}/report"
        self.server = None
        self.thread = None
        self.arrivals = []
        self.lock = threading.Lock()
        self.hold = None
        self.accepted = threading.Event()
        self.release = threading.Event()

    def start(self):
        self.server = ThreadingHTTPServer((self.bind, self.port), PersistentReport if self.keep_alive else Report,
                                          bind_and_activate=False)
        if self.backlog is not None:
            self.server.request_queue_size = self.backlog
        self.server.server_bind()
        self.server.server_activate()
        self.server.receiver = self
        self.server.socket = self.tls.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def stop(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            self.thread.join(timeout=3)
            self.server = None

    def receive(self, event, event_id, delivery_id, sent_ns):
        with self.lock:
            self.arrivals.append((event, event_id, delivery_id, sent_ns))
            with self.log.open("a") as log:
                log.write(json.dumps(self.arrivals[-1]) + "\n")
                log.flush()
                os.fsync(log.fileno())
            hold = self.hold == event.get("detail", {}).get("case") and not self.accepted.is_set()
            if hold:
                self.accepted.set()
        if hold:
            self.release.wait(8)


class Report(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        if self.path != "/report" or self.headers.get("Authorization") != "Bearer isolated-receiver":
            self.send_error(403)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.receiver.receive(body, self.headers["X-Weeny-Event-Id"],
                                     self.headers["X-Weeny-Delivery-Id"], time_ns())
        with contextlib.suppress(OSError):
            self.send_response(204)
            self.end_headers()


class PersistentReport(Report):
    protocol_version = "HTTP/1.1"


def settings(queue, receiver=None):
    https = {}
    if receiver:
        https[https_arn("reporting")] = {"url": receiver.url, "bearer_token": "isolated-receiver"}
        https[https_arn("rejected")] = {"url": receiver.url + "-invalid"}
    config = {
        "region": REGION, "account_id": ACCOUNT, "queues": queue.queues,
        "https_targets": https,
        "principals": {ACCESS: {"secret_key": SECRET, "targets": list(queue.queues) + list(https)},
                       "restricted-test-key": {"secret_key": "restricted-test-secret"}},
    }
    if receiver:
        config["outbound_ca_file"] = str(receiver.ca)
    return config


class Node(Process):
    def __init__(self, binary, directory, config, name, node_id=None, snapshot_interval=12, delivery_concurrency=12, used_ports=None):
        used_ports = set() if used_ports is None else used_ports
        port, cluster_port = distinct_port(used_ports), distinct_port(used_ports)
        self.endpoint, self.cluster_url = url(port), url(cluster_port)
        self.binary, self.config = str(binary), config
        self.data = directory / name
        self.log = directory / f"{name}.log"
        self.node_id = node_id
        self.delivery_concurrency = delivery_concurrency
        self.snapshot_interval = snapshot_interval
        self.host = None
        self.client = client("events", self.endpoint)

    def command(self, binary, data, config):
        command = [binary, "serve", "--listen", self.endpoint.removeprefix("http://"),
                   "--data-dir", str(data), "--config", str(config), "--delivery-concurrency", str(self.delivery_concurrency)]
        if self.node_id:
            command += ["--node-id", str(self.node_id), "--cluster-listen", self.cluster_url.removeprefix("http://"),
                        "--snapshot-interval", str(self.snapshot_interval)]
        return command

    def start(self):
        env = {**os.environ, "WEENY_EVENTBRIDGE_CLUSTER_TOKEN": TOKEN} if self.node_id else os.environ
        self.launch(self.command(self.binary, self.data, self.config), self.log, env=env)
        eventual(lambda: http(f"{self.endpoint}/healthz"), 20)

    def admin(self, action, body=None):
        return http(f"{self.cluster_url}/cluster/{action}", body, token=TOKEN, timeout=40)

    def backup(self, output):
        subprocess.run([self.binary, "backup", "--data-dir", self.data, "--output", output], check=True)

    def restore(self, source):
        subprocess.run([self.binary, "restore", "--data-dir", self.data, "--input", source], check=True)

    def remove_files(self):
        pass


class RemoteNode(Node):
    def __init__(self, binary, directory, config, name, node_id, address, host):
        super().__init__(binary, directory, config, name, node_id)
        self.host = host
        self.ssh = ["ssh", "-o", "BatchMode=yes", "--", host]
        self.scp = ["scp", "-q", "-o", "BatchMode=yes", "--"]
        ipaddress.IPv4Address(address)
        self.endpoint = self.endpoint.replace("127.0.0.1", address)
        self.cluster_url = self.cluster_url.replace("127.0.0.1", address)
        self.client = client("events", self.endpoint)
        self.remote = self.output(["mktemp", "-d", "/tmp/weeny-eventbridge-proof.XXXXXXXX"]).strip()
        assert self.remote.startswith("/tmp/weeny-eventbridge-proof.") and self.remote.rsplit(".", 1)[1].isalnum()
        self.remote_bin = f"{self.remote}/eventbridge"
        self.remote_data = f"{self.remote}/data"
        self.remote_config = f"{self.remote}/config.json"
        try:
            self.copy(binary, self.remote_bin)
            self.output(["chmod", "700", self.remote_bin])
            document = json.loads(config.read_text())
            if cert := document.get("outbound_ca_file"):
                document["outbound_ca_file"] = f"{self.remote}/receiver.pem"
                self.copy(cert, document["outbound_ca_file"])
            remote_json = directory / f"{name}.json"
            remote_json.write_text(json.dumps(document))
            self.copy(remote_json, self.remote_config)
        except BaseException:
            self.remove_files()
            raise

    def output(self, command):
        return subprocess.check_output([*self.ssh, shlex.join(command)], text=True, timeout=30)

    def copy(self, source, destination):
        subprocess.run([*self.scp, str(source), f"{self.host}:{destination}"], check=True, timeout=60)

    def start(self):
        command = self.command(self.remote_bin, self.remote_data, self.remote_config)
        entry = f"umask 077; echo $$ > {self.remote}/pid; exec env WEENY_EVENTBRIDGE_CLUSTER_TOKEN={TOKEN} {shlex.join(command)}"
        self.launch([*self.ssh, entry], self.log)
        eventual(lambda: http(f"{self.endpoint}/healthz"), 20)

    def kill(self):
        if self.process and self.process.poll() is None:
            pid = shlex.quote(f"{self.remote}/pid")
            path = shlex.quote(self.remote_bin)
            command = f'pid=$(cat {pid}) && [ "$(readlink /proc/$pid/exe)" = {path} ] && kill -{signal.SIGKILL.name[3:]} "$pid"'
            subprocess.run([*self.ssh, command], check=True, timeout=15)
            self.process.wait(timeout=15)

    def backup(self, output):
        path = f"{self.remote}/backup.sqlite"
        self.output([self.remote_bin, "backup", "--data-dir", self.remote_data, "--output", path])
        subprocess.run([*self.scp, f"{self.host}:{path}", str(output)], check=True, timeout=60)

    def restore(self, source):
        path = f"{self.remote}/source.sqlite"
        self.copy(source, path)
        self.output([self.remote_bin, "restore", "--data-dir", self.remote_data, "--input", path])

    def remove_files(self):
        self.output(["rm", "-rf", "--", self.remote])


def leader(nodes):
    def ready():
        for node in nodes:
            if node.process and node.process.poll() is None:
                with contextlib.suppress(OSError):
                    if http(f"{node.endpoint}/readyz", timeout=3):
                        return node
        return None
    return eventual(ready)


def initialize(nodes):
    args = {node.node_id: node.cluster_url for node in nodes}
    nodes[0].admin("initialize", args)
    return leader(nodes)
