#!/usr/bin/env python3
"""Exercise authenticated S3 through two independent loopback mirror nodes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from hardening_ports import free_port
from mirror_admin import check_admin_portals, open_mirror_status, wait_for_mirror_update


NODE_IDS = ("a", "b")
CATALOG_BACKENDS = ("maps", "ordered", "disk")
NODE_LIMIT = 768 * 1024 * 1024
CONTROL = Path(__file__).resolve().parent / "scripts" / "mirror_e2e_control.exs"
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def memory_limits(group):
    limit = (group / "memory.max").read_text().strip()
    swap = (group / "memory.swap.max").read_text().strip()
    require((limit, swap) == (str(NODE_LIMIT), "0"), "expected 768 MiB and no swap per peer")
    return {"memory_max": int(limit), "swap_max": int(swap)}


def memory_receipt(group):
    events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
    return dict(memory_limits(group), peak=int((group / "memory.peak").read_text()),
                oom=int(events["oom"]), oom_kill=int(events["oom_kill"]))


class MirrorPair:
    def __init__(self, root, timeout, release_bin=None, *, checkpoints=False, catalog_backend=None,
                 cgroup_parent=None):
        require(catalog_backend is None or catalog_backend in CATALOG_BACKENDS, "unknown catalog backend")
        require(checkpoints or catalog_backend in (None, "maps"), "catalog backend requires checkpoints")
        self.root = root
        self.timeout = timeout
        self.release_bin = release_bin
        self.catalog_backend = catalog_backend
        self.cgroup_parent = cgroup_parent
        self.groups = {}
        self.epmd = None
        self.run_id = secrets.token_hex(6)
        self.names = {node: f"ess_mirror_{self.run_id}_{node}@127.0.0.1" for node in NODE_IDS}
        self.ports = {
            node: {"s3": free_port(), "internal": free_port(), "admin": free_port()}
            for node in NODE_IDS
        }
        self.processes = {}
        self.release_tmp_dirs = []
        self.cookie = secrets.token_hex(24)
        self.master_key = secrets.token_hex(32)
        self.internal_secret = secrets.token_hex(32)
        self.admin_password = secrets.token_hex(24)
        self.secret_key_base = secrets.token_hex(32)
        self.access_key = f"AKIA{secrets.token_hex(8).upper()}"
        self.secret_key = secrets.token_hex(20)
        self.env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("ESS_", "CONCORD_", "E2E_", "RELEASE_"))
        }
        self.env.update(MIX_ENV="prod", PAGER="cat")
        self.env.setdefault("ERL_FLAGS", "+S 4:4 +SDcpu 2 +SDio 2")
        if checkpoints:
            self.env.update(ESS_MIRROR_CHECKPOINT_ENABLED="true", ESS_SCRUB_ENABLED="true")
        if catalog_backend:
            self.env["ESS_MIRROR_CATALOG_BACKEND"] = catalog_backend

    def start_epmd(self):
        # Keep the controller and shared epmd outside both disposable leaves.
        port = str(free_port())
        self.env["ERL_EPMD_PORT"] = port
        self.env["ERL_FLAGS"] += " -start_epmd false"
        self.epmd = subprocess.Popen(["epmd", "-address", "127.0.0.1", "-port", port],
                                     stdin=subprocess.DEVNULL)

        def running():
            require(self.epmd.poll() is None, "isolated epmd exited")
            return subprocess.run(["epmd", "-port", port, "-names"],
                                  capture_output=True, timeout=5).returncode == 0

        self.wait("isolated epmd", running)

    def limited_command(self, node, command):
        if node not in self.groups:
            group = self.cgroup_parent / f"ess-{self.run_id}-{node}"
            group.mkdir()
            self.groups[node] = group
            (group / "memory.max").write_text(str(NODE_LIMIT))
            (group / "memory.swap.max").write_text("0")
        group = self.groups[node]
        memory_limits(group)
        # Join before launching the VM. exec keeps the process-group leader
        # and the exact signal return code checked by the crash scenarios.
        return ["sh", "-ec", 'echo "$$" > "$1/cgroup.procs"; shift; exec "$@"',
                "join-ess-peer", str(group), *command]

    def endpoint(self, node):
        return f"http://127.0.0.1:{self.ports[node]['s3']}"

    def internal_endpoint(self, node):
        return f"http://127.0.0.1:{self.ports[node]['internal']}"

    def admin_endpoint(self, node):
        return f"http://127.0.0.1:{self.ports[node]['admin']}"

    def client(self, node, **options):
        return boto3.client(
            "s3", endpoint_url=self.endpoint(node), region_name="us-east-1",
            aws_access_key_id=self.access_key, aws_secret_access_key=self.secret_key,
            config=Config(
                signature_version="s3v4", s3={"addressing_style": "path"},
                retries={"total_max_attempts": 1}, connect_timeout=2, read_timeout=30,
                proxies={}, **options,
            ),
        )

    def start(self, node, bootstrap=False):
        require(node not in self.processes, f"{node} is already running")
        if self.cgroup_parent is not None and self.epmd is None:
            self.cgroup_parent = self.cgroup_parent.resolve(strict=True)
            require(self.cgroup_parent.is_relative_to("/sys/fs/cgroup") and
                    "memory" in (self.cgroup_parent / "cgroup.subtree_control").read_text().split(),
                    "a delegated cgroup v2 parent with memory enabled is required")
            self.start_epmd()
        root = self.root / node
        root.mkdir(exist_ok=True)
        members = ",".join(f"{member}={self.names[member]}" for member in NODE_IDS)
        internal_port = self.ports[node]["internal"]
        env = dict(
            self.env,
            ESS_MODE="mirror", ESS_INSTANCE=node, ESS_DATA_ROOT=str(root),
            ESS_METADATA_ROOT=str(root / "metadata"), ESS_BLOB_ROOT=str(root / "blob"),
            ESS_TMP_ROOT=str(root / "tmp"), ESS_NODE_ID=node, ESS_NODE_ROLE="data",
            ESS_CLUSTER_NAME=f"ess-mirror-{self.run_id}", ESS_CLUSTER_TOPOLOGY="static",
            ESS_CLUSTER_MEMBERS=members, ESS_CLUSTER_BOOTSTRAP=str(bootstrap).lower(),
            ESS_CONCORD_COMMAND_VERSION="1",
            ESS_PUBLIC_S3_ENABLED="true", ESS_CLUSTER_DATA_PLANE_ENABLED="true",
            ESS_WEB_ENABLED="true", ESS_S3_AUTH_ENABLED="true",
            ESS_ADMIN_PORT=str(self.ports[node]["admin"]), PHX_HOST="127.0.0.1",
            ESS_ADMIN_PASSWORD_HASH=hashlib.sha256(self.admin_password.encode()).hexdigest(),
            SECRET_KEY_BASE=self.secret_key_base,
            ESS_INTERNAL_PORT=str(internal_port), ESS_S3_PORT=str(self.ports[node]["s3"]),
            ESS_INTERNAL_BIND="127.0.0.1",
            ESS_INTERNAL_ADVERTISED_URL=self.internal_endpoint(node),
            ESS_INTERNAL_SECRET=self.internal_secret, ESS_MASTER_KEY=self.master_key,
            ESS_REPLICATION_FACTOR="2", ESS_WRITE_QUORUM="2",
            ESS_ALLOW_DEGRADED_WRITES="true", ESS_REPAIR_ENABLED="true",
            ESS_SCRUB_ENABLED=self.env.get("ESS_SCRUB_ENABLED", "false"),
        )
        if self.release_bin:
            release_tmp = tempfile.mkdtemp(prefix="release-tmp-", dir=root)
            self.release_tmp_dirs.append(release_tmp)
            env.update(
                RELEASE_DISTRIBUTION="name", RELEASE_NODE=self.names[node], RELEASE_COOKIE=self.cookie,
                RELEASE_TMP=release_tmp,
            )
            command = [str(self.release_bin), "start"]
        else:
            command = ["elixir", "--name", self.names[node], "--cookie", self.cookie,
                       "-S", "mix", "phx.server", "--no-compile"]
        if self.cgroup_parent is not None:
            command = self.limited_command(node, command)

        with (self.root / f"{node}.log").open("a", encoding="utf-8") as log:
            print(f"Starting {node}, bootstrap={bootstrap}", file=log, flush=True)
            process = subprocess.Popen(
                command,
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.processes[node] = process
        self.event("start", node=node, pid=process.pid, bootstrap=bootstrap)

    def stop(self, node, crash=False):
        process = self.processes[node]
        alive = process.poll() is None
        if alive:
            try:
                os.killpg(process.pid, signal.SIGKILL if crash else signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            code = process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            code = process.wait(timeout=10)
        del self.processes[node]
        self.event("stopped", node=node, pid=process.pid, returncode=code)
        if crash:
            require(alive and code == -signal.SIGKILL, f"failed to crash the live {node} BEAM")

    def close(self):
        for node in reversed(tuple(self.processes)):
            self.stop(node)
        if self.epmd is not None:
            self.epmd.terminate()
            self.epmd.wait(timeout=5)
        # Config provider output may contain generated credentials.
        for path in self.release_tmp_dirs:
            shutil.rmtree(path)
        receipts = []
        for node, group in self.groups.items():
            try:
                self.wait(f"{node} cgroup to empty", lambda: not (group / "cgroup.procs").read_text())
                receipt = memory_receipt(group)
                self.event("memory", node=node, **receipt)
                receipts.append(receipt)
            finally:
                group.rmdir()
        require(all(r["peak"] > 0 and r["oom"] == r["oom_kill"] == 0 for r in receipts),
                "missing memory evidence or OOM during the mirror run")

    def control(self, target, *args, timeout=40, **options):
        env = dict(self.env, ESS_MIRROR_E2E_TARGET=self.names[target], **options)
        return subprocess.run(
            ["elixir", "--hidden", "--name", f"ess_mirror_ctl_{self.run_id}@127.0.0.1",
             "--cookie", self.cookie, str(CONTROL), *args],
            env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout,
        )

    def control_ok(self, target, *args, **options):
        return self.control(target, *args, **options).returncode == 0

    def seed(self, target):
        require(self.control_ok(target, "seed", ESS_MIRROR_E2E_ACCESS_KEY=self.access_key,
                                ESS_MIRROR_E2E_SECRET_KEY=self.secret_key),
                "could not seed authenticated S3 access")

    def journal_index(self, node):
        result = self.control(node, "index", timeout=8)
        require(result.returncode == 0, f"could not get {node} metadata WAL index")
        return int(result.stdout.strip())

    @staticmethod
    def event(stage, **details):
        print(json.dumps(dict(stage=stage, **details), sort_keys=True), flush=True)

    def wait(self, description, check):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            for node, process in self.processes.items():
                require(process.poll() is None, f"{node} exited: inspect {self.root / (node + '.log')}")
            if check():
                return
            time.sleep(0.25)
        raise AssertionError(f"timed out waiting for {description}")

    def wait_ready(self, *nodes):
        self.wait(f"{', '.join(nodes)} S3 readiness",
                  lambda: all(self.http_status(node, "/health/ready") == 200 for node in nodes))

    def http_status(self, node, path):
        return self.request_status(self.endpoint(node) + path)

    @staticmethod
    def request_status(url, method="GET"):
        try:
            with HTTP.open(urllib.request.Request(url, method=method), timeout=3) as response:
                return response.status
        except urllib.error.HTTPError as error:
            return error.code
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            return None

    def wait_state(self, state, leader=None):
        expected_leader = self.names[leader] if leader else ""
        self.wait(f"both metadata replicas to report {state}",
                  lambda: all(self.control_ok(local, "status", state, self.names[peer],
                                              expected_leader, timeout=8)
                              for local, peer in [("a", "b"), ("b", "a")]))

    def wait_mirrored(self, leader=None):
        self.wait_state("mirrored", leader)
        for node, group in self.groups.items():
            require(str(self.processes[node].pid) in (group / "cgroup.procs").read_text().split(),
                    f"{node} is outside its memory limit")
        if self.catalog_backend:
            for node in NODE_IDS:
                status = self.catalog(node)
                self.event("catalog", node=node, **status)
                require(status["backend"] == self.catalog_backend, f"{node} has the wrong catalog backend")

    def catalog(self, node):
        result = self.control(node, "catalog", timeout=8)
        require(result.returncode == 0, f"could not inspect {node} catalog")
        return json.loads(result.stdout)

    def cas_path(self, node, payload):
        expected = hashlib.sha256(payload).hexdigest()
        return self.root / node / "blob" / "objects" / "sha256" / expected[:2] / expected[2:]

    def has_copy(self, node, payload):
        path = self.cas_path(node, payload)
        try:
            with path.open("rb") as handle:
                return hashlib.file_digest(handle, "sha256").hexdigest() == path.parent.name + path.name
        except FileNotFoundError:
            return False

    def assert_mirrored(self, payload):
        for node in NODE_IDS:
            require(self.has_copy(node, payload), f"acknowledged body absent from {node}'s CAS")

    def wait_repair(self, node, *payloads):
        hashes = [hashlib.sha256(payload).hexdigest() for payload in payloads]

        def repaired():
            return (all(self.has_copy(node, payload) for payload in payloads)
                    and self.control_ok(node, "copies", *hashes, timeout=25))

        self.wait(f"{node} to restore all expected blobs and location records", repaired)


def get(client, bucket, key, **options):
    body = client.get_object(Bucket=bucket, Key=key, **options)["Body"]
    try:
        return body.read()
    finally:
        body.close()


def assert_missing(client, bucket, key, **options):
    try:
        get(client, bucket, key, **options)
    except ClientError as error:
        status = error.response["ResponseMetadata"]["HTTPStatusCode"]
        require(status == 404, f"{bucket}/{key} returned {status} instead of 404")
    else:
        raise AssertionError(f"{bucket}/{key} should be absent")


def put(client, bucket, key, payload):
    response = client.put_object(Bucket=bucket, Key=key, Body=payload)
    return response.get("VersionId")


def check_aged_scrubs(pair, clients, bucket, payload):
    digest = hashlib.sha256(payload).hexdigest()
    require(pair.control_ok("a", "age-scrub", digest), "could not age the two synthetic replicas")
    key = "during-scrub"
    upload = clients[0].create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    bodies = [b"s" * (5 * 1024 * 1024), b"paired multipart"]
    parts = []
    for number, (client, body) in enumerate(zip(clients, bodies), start=1):
        part = client.upload_part(Bucket=bucket, Key=key, UploadId=upload,
                                  PartNumber=number, Body=body)
        parts.append({"PartNumber": number, "ETag": part["ETag"]})
    result = clients[0].complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=upload,
        MultipartUpload={"Parts": parts})
    etag = hashlib.md5(b"".join(hashlib.md5(body).digest() for body in bodies)).hexdigest()
    require(result.get("ETag") == f'"{etag}-2"', "incorrect multipart completion result")
    expected = b"".join(bodies)

    def scrubbed():
        for node, client in zip(NODE_IDS, clients):
            require(pair.http_status(node, "/health/ready") == 200, f"{node} lost readiness during scrub")
            require(get(client, bucket, "resumed") == payload, f"{node} lost the scrubbed object")
        return pair.control_ok("a", "scrubbed", digest)

    pair.wait("both fenced scrub jobs to complete", scrubbed)
    for node, client in zip(NODE_IDS, clients):
        require(get(client, bucket, key) == expected, f"{node} lost multipart bytes")
    pair.event("aged_scrubs_completed", nodes=NODE_IDS)


def check_healthy_write_failure(pair, a, b, bucket):
    payload = b"copy blocked on an otherwise healthy peer"
    destination = pair.cas_path("b", payload)
    destination.mkdir(parents=True)
    try:
        try:
            put(a, bucket, "retry-copy", payload)
        except ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            require(status == 503, f"failed replica write returned {status} instead of 503")
        else:
            raise AssertionError("healthy mirror acknowledged a write with one copy")
    finally:
        destination.rmdir()

    pair.wait_mirrored()
    assert_missing(a, bucket, "retry-copy")
    assert_missing(b, bucket, "retry-copy")
    put(a, bucket, "retry-copy", payload)
    pair.assert_mirrored(payload)


def check_distribution_split(pair, a, b, bucket):
    key = "split-gc-fixture"
    upload = b.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    replicated_part = b"an incomplete upload must survive the passive node's GC"
    etag = a.upload_part(Bucket=bucket, Key=key, UploadId=upload, PartNumber=1,
                         Body=replicated_part)["ETag"]
    pair.assert_mirrored(replicated_part)
    endpoints = [("a", "b"), ("b", "a")]
    try:
        for local, peer in endpoints:
            require(pair.control_ok(local, "peer_cookie", pair.names[peer], "cut", timeout=8),
                    f"could not prevent {local} from reconnecting during the distribution cut")
        require(pair.control_ok("a", "disconnect", pair.names["b"], timeout=8),
                "could not disconnect the metadata replicas")
        pair.wait_state("degraded")
        for node in NODE_IDS:
            require(pair.http_status(node, "/health") == 200, f"{node} public HTTP was interrupted")
            require(pair.request_status(pair.internal_endpoint(node) + "/internal/v1/health", "HEAD") == 401,
                    f"{node} private HTTP was interrupted")

        writer_head = pair.journal_index("a")
        passive_head = pair.journal_index("b")
        isolated_write = b"single-writer data admitted during the distribution cut"
        put(a, bucket, "split-write", isolated_write)
        writer_after = pair.journal_index("a")
        require(writer_after > writer_head, "active metadata WAL did not advance")

        time.sleep(1.05)  # Move the fixture beyond the GC callback's age threshold.
        require(pair.control_ok("b", "sweep", timeout=15), "passive MPU GC callback failed")
        require(pair.journal_index("b") == passive_head, "passive MPU GC forked the metadata WAL")
    finally:
        for local, peer in endpoints:
            require(pair.control_ok(local, "peer_cookie", pair.names[peer], "restore", timeout=8),
                    f"could not restore {local}'s distribution cookie")

    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored(leader="a")
    pair.wait_repair("b", isolated_write)
    require(get(b, bucket, "split-write") == isolated_write, "passive endpoint did not catch up")
    b.complete_multipart_upload(Bucket=bucket, Key=key, UploadId=upload,
                                MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})
    require(get(a, bucket, key) == replicated_part, "passive GC aborted the paired upload")
    pair.event("distribution_cut_recovered", passive_wal_index=passive_head, writer="a",
               writer_wal_before=writer_head, writer_wal_after=writer_after)


def check_stale_start(pair, stale_client, bucket, key="replace"):
    pair.wait("stale a listener", lambda: pair.http_status("a", "/health") == 200)
    require(pair.http_status("a", "/health/ready") == 503, "stale a entered readiness on its own")
    operations = [
        lambda: get(stale_client, bucket, key),
        lambda: put(stale_client, bucket, "stale-write", b"stale write must stay uncommitted"),
    ]
    for operation in operations:
        try:
            operation()
        except ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            require(status == 503, f"stale node returned {status} instead of 503")
        else:
            raise AssertionError("stale node served an object request before rejoin")
    pair.event("stale_start_gated", node="a")


def exercise(pair):
    pair.start("a", bootstrap=True)
    pair.start("b", bootstrap=True)
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored(leader="a")
    check_admin_portals(pair, NODE_IDS, require)
    pair.event("admin_portals_consistent", nodes=NODE_IDS)
    open_mirror_status(pair, "b", require)
    pair.seed("a")
    a, b = (pair.client(node) for node in NODE_IDS)
    plain = f"mirror-plain-{pair.run_id}"
    history = f"mirror-history-{pair.run_id}"
    a.create_bucket(Bucket=plain)
    b.create_bucket(Bucket=history)
    a.put_bucket_versioning(Bucket=history, VersioningConfiguration={"Status": "Enabled"})
    check_healthy_write_failure(pair, a, b, plain)
    check_distribution_split(pair, a, b, plain)

    initial = b"initial plain object via a"
    original = b"original version from b"
    parts = [b"m" * (5 * 1024 * 1024), b"multipart final part"]
    put(a, plain, "replace", initial)
    pair.assert_mirrored(initial)
    put(a, plain, "remove", b"ordinary deletion target")
    first = put(b, history, "revision", original)
    removed = put(a, history, "purge", b"delete one specific version")
    require(first and removed, "versioned writes must return version IDs")

    # Both ingress requests target the same versioned key and have one shared head.
    contenders = [b"race from a", b"race from b"]
    with ThreadPoolExecutor(max_workers=2) as executor:
        writes = [executor.submit(put, client, history, "race", payload)
                  for client, payload in zip((a, b), contenders)]
        ids = [write.result() for write in writes]
    require(len(set(ids)) == 2 and all(ids), "concurrent puts lost a version")
    for version, payload in zip(ids, contenders):
        pair.assert_mirrored(payload)
        require(get(a, history, "race", VersionId=version) == payload, "missing contested version")
    head = get(a, history, "race")
    require(head in contenders and get(b, history, "race") == head, "ingress heads disagree")

    upload = a.create_multipart_upload(Bucket=plain, Key="multipart")["UploadId"]
    completed_parts = []
    for number, (client, payload) in enumerate(zip((a, b), parts), start=1):
        etag = client.upload_part(Bucket=plain, Key="multipart", UploadId=upload,
                                  PartNumber=number, Body=payload)["ETag"]
        completed_parts.append({"PartNumber": number, "ETag": etag})
        pair.assert_mirrored(payload)
    require(pair.control_ok("a", "prepare", plain, upload, *(part["ETag"] for part in completed_parts)),
            "could not prepare the multipart completion before the crash")
    composed = b"".join(parts)
    require(get(b, plain, "replace") == initial, "b could not read a's acknowledged write")
    require(get(a, history, "revision", VersionId=first) == original,
            "a could not read b's acknowledged write")

    # Crash immediately after acknowledging a write and checking both physical copies.
    last = b"acknowledged moments before primary loss"
    put(a, plain, "last", last)
    pair.assert_mirrored(last)
    pair.stop("a", crash=True)
    pair.wait_ready("b")
    require(get(b, plain, "last") == last, "b lost the acknowledged write from a")

    changed = b"plain overwrite during the first outage"
    offline = b"new object while only b survived"
    next_version = b"second version while only b survived"
    put(b, plain, "replace", changed)
    put(b, plain, "offline-b", offline)
    b.delete_object(Bucket=plain, Key="remove")
    second = put(b, history, "revision", next_version)
    b.delete_object(Bucket=history, Key="purge", VersionId=removed)
    marker = b.delete_object(Bucket=history, Key="revision")
    require(second and second != first and marker.get("DeleteMarker") and marker.get("VersionId"),
            "degraded writes did not retain version and marker identities")
    b.complete_multipart_upload(
        Bucket=plain, Key="multipart", UploadId=upload,
        MultipartUpload={"Parts": completed_parts},
    )
    require(get(b, plain, "multipart") == composed, "b could not finish multipart after loss of a")
    pair.event("degraded_writes", survivor="b")

    if pair.env.get("ESS_MIRROR_CHECKPOINT_ENABLED") == "true":
        # Force the returning peer behind the retained suffix. Its recovery
        # must now transfer the snapshot and verify the missing CAS bytes.
        committed = pair.journal_index("b")
        require(pair.control_ok("b", "checkpoint", str(committed)),
                "survivor did not checkpoint the acknowledged degraded writes")
        pair.event("checkpoint_published", node="b", minimum_base=committed)

    # An older disk can restart while the only up-to-date disk is still offline.
    pair.stop("b", crash=True)
    pair.start("a")
    check_stale_start(pair, a, plain)
    pair.start("b")
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored(leader="b")
    pair.wait_repair("a", changed, offline, next_version, composed)
    pair.event("repaired", node="a")
    portal, mirror_view = open_mirror_status(pair, "a", require)
    # Continuously poll the same authenticated LiveView across the lifecycle changes.
    with ThreadPoolExecutor(max_workers=1) as executor:
        degraded = executor.submit(wait_for_mirror_update, portal, mirror_view, pair.timeout,
                                   "Degraded", "Unreachable", pair.names["a"])
        pair.stop("b", crash=True)
        degraded.result()
        pair.event("admin_mirror_degraded", observer="a")
        rejoined = executor.submit(wait_for_mirror_update, portal, mirror_view, pair.timeout,
                                   "Mirrored", "Reachable")
        pair.wait_ready("a")
        for key, payload in [("replace", changed), ("offline-b", offline), ("multipart", composed), ("last", last)]:
            require(get(a, plain, key) == payload, f"a did not recover {key}")
        assert_missing(a, plain, "remove")
        assert_missing(a, plain, "stale-write")
        assert_missing(a, history, "purge", VersionId=removed)
        assert_missing(a, history, "revision")
        require(get(a, history, "revision", VersionId=first) == original, "original version did not survive")
        require(get(a, history, "revision", VersionId=second) == next_version, "new version did not recover")
        markers = a.list_object_versions(Bucket=history, Prefix="revision")["DeleteMarkers"]
        require(any(entry["VersionId"] == marker["VersionId"] and entry["IsLatest"] for entry in markers),
                "degraded delete marker was not recovered as the current version")

        offline_a = b"new object while only a survived"
        put(a, plain, "offline-a", offline_a)
        a.delete_object(Bucket=plain, Key="offline-b")
        pair.event("degraded_writes", survivor="a")
        pair.start("b")
        pair.wait_ready(*NODE_IDS)
        pair.wait_mirrored(leader="a")
        rejoined.result()
        pair.event("admin_mirror_rejoined", observer="a")
    pair.wait_repair("b", offline_a)
    pair.event("repaired", node="b")
    resumed = b"new synchronous write after full repair"
    put(b, plain, "resumed", resumed)
    pair.assert_mirrored(resumed)
    pair.stop("a", crash=True)
    pair.wait_ready("b")
    require(get(b, plain, "offline-a") == offline_a, "b did not recover the second outage write")
    require(get(b, plain, "resumed") == resumed, "b lost the write after the second recovery")
    assert_missing(b, plain, "offline-b")

    # Stop both rejoined nodes and recover solely from their existing stores.
    pair.start("a")
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored()
    pair.stop("a", crash=True)
    pair.stop("b", crash=True)
    pair.start("a")
    pair.start("b")
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored()
    require(get(a, plain, "resumed") == resumed, "a lost an acknowledged PUT on cold restart")
    require(get(b, plain, "multipart") == composed, "b lost the completed multipart object on cold restart")
    require(get(a, history, "revision", VersionId=second) == next_version,
            "a lost version history on cold restart")
    assert_missing(b, history, "revision")
    pair.event("cold_restart", nodes=NODE_IDS)
    if pair.env.get("ESS_SCRUB_ENABLED") == "true":
        check_aged_scrubs(pair, (a, b), plain, resumed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=90, help="seconds per startup/repair check")
    parser.add_argument("--release-bin", type=Path, help="use this packaged bin/ess executable")
    parser.add_argument("--checkpoints", action="store_true",
                        help="enable mirror checkpoints and force a stale-peer snapshot transfer")
    parser.add_argument("--catalog-backend", choices=CATALOG_BACKENDS,
                        help="select and verify the local Concord catalog on both peers")
    parser.add_argument("--cgroup-parent", type=Path,
                        help="delegated Linux cgroup v2 parent for two 768 MiB no-swap peers")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    if args.catalog_backend in ("ordered", "disk") and not args.checkpoints:
        parser.error("--catalog-backend ordered or disk requires --checkpoints")
    release_bin = args.release_bin.absolute() if args.release_bin else None
    if release_bin and not (release_bin.is_file() and os.access(release_bin, os.X_OK)):
        parser.error("--release-bin must refer to an executable bin/ess")
    root = Path(tempfile.mkdtemp(prefix="ess-mirror-e2e-"))
    pair = MirrorPair(root, args.timeout, release_bin, checkpoints=args.checkpoints,
                      catalog_backend=args.catalog_backend, cgroup_parent=args.cgroup_parent)
    pair.event("disposable_roots", path=str(root),
               startup="release" if release_bin else "mix")

    def stop(_signal, _frame):
        raise SystemExit(128 + signal.SIGTERM)

    signal.signal(signal.SIGTERM, stop)
    try:
        exercise(pair)
    finally:
        pair.close()
    pair.event("passed", profile="native-two-node-mirror")


if __name__ == "__main__":
    main()
