"""Signed, disposable two-peer regression for ESS #37. No external endpoints."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
import hashlib
import json
from pathlib import Path
import tempfile
import threading
import urllib.error

from botocore.exceptions import ClientError

import mirror_capacity as capacity
from run_mirror_acceptance import HTTP, MirrorPair, NODE_IDS, get, require
from s3_hardening_phase1 import Admission


PART_SIZE = 16 * 1024 * 1024
PARTS = 66
KEY = "multipart.bin"


def mirror_reason(error):
    headers = error.response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
    reason = headers.get("x-ess-mirror-reason")
    if reason in ("metadata_timeout", "metadata_unavailable", "mirror_unarmed",
                  "mirror_recovering", "mirror_not_ready"):
        return reason
    return None


def ready(pair, node):
    try:
        with HTTP.open(pair.endpoint(node) + "/health/ready", timeout=3) as response:
            return response.status
    except urllib.error.HTTPError as error:
        with error:
            try:
                checks = json.load(error).get("checks", {})
            except (OSError, ValueError):
                return {"status": error.code, "invalid_body": True}
        meta = checks.get("metadata", {})
        flags = {name: meta[name] for name in ("armed", "peer_armed") if type(meta.get(name)) is bool}
        if meta.get("state") in ("mirrored", "recovering", "degraded"):
            flags["state"] = meta["state"]
        data = checks.get("data", {})
        if data.get("ready") is False and data.get("reason") in (
            "timeout", "cluster_not_ready", "mirror_not_ready", "insufficient_healthy_nodes",
            "storage_engine_not_running", "invalid_storage_roots", "check_failed", "unavailable",
        ):
            flags["data_reason"] = data["reason"]
        return {name: checks.get(name, {}).get("ready") for name in ("metadata", "data")} | {
            "status": error.code,
            "metadata_timeout": meta.get("reason") == "timeout",
            **flags,
        }
    except OSError:
        return "connection-failed"


def probe(pair, node, client, bucket, body):
    result = {"ready": ready(pair, node)}
    # Preserve the signed checks even when metadata readiness has failed.
    for name, check in (
        ("list", lambda: any(b["Name"] == bucket for b in client.list_buckets()["Buckets"])),
        ("get", lambda: get(client, bucket, "key-0") == body),
    ):
        try:
            result[name] = check()
        except ClientError as error:
            result[name] = error.response["ResponseMetadata"]["HTTPStatusCode"]
            if reason := mirror_reason(error):
                result[name + "_reason"] = reason
        except Exception as error:
            result[name] = type(error).__name__
    return result


@contextmanager
def observe(pair, bucket, body):
    clients = [pair.client(node) for node in NODE_IDS]
    stop = threading.Event()
    started = threading.Event()

    def sample():
        count = failures = 0
        expected = {"ready": 200, "list": True, "get": True}
        with ThreadPoolExecutor(2) as pool:
            while not stop.is_set():
                rows = list(pool.map(lambda args: probe(pair, *args, bucket, body),
                                     zip(NODE_IDS, clients)))
                count += 1
                if any(row != expected for row in rows):
                    failures += 1
                    pair.event("paired_probe_failure", sample=count, a=rows[0], b=rows[1])
                started.set()
                stop.wait(1)
        pair.event("paired_probes", count=count, failed=failures)
        require(count and not failures, "paired readiness or signed read failed")

    with ThreadPoolExecutor(1) as worker:
        result = worker.submit(sample)
        try:
            require(started.wait(75), "no paired probe completed")
            yield
        except BaseException as original:
            stop.set()
            try:
                result.result()
            except Exception as probe_error:
                original.add_note(f"Concurrent paired probes also failed ({type(probe_error).__name__})")
            raise
        else:
            stop.set()
            result.result()


def multipart(pair, clients, bucket):
    args = dict(Bucket=bucket, Key=KEY)
    upload = clients[0].create_multipart_upload(**args)["UploadId"]
    whole = hashlib.sha256()
    checksums = []

    def send(number, data):
        response = clients[(number - 1) % 2].upload_part(
            **args, UploadId=upload, PartNumber=number, Body=data)
        return {"PartNumber": number, "ETag": response["ETag"]}

    # At most two distinct parts are submitted at a time. Keep only digests.
    parts = []
    with ThreadPoolExecutor(2) as pool:
        for first in range(1, PARTS + 1, 2):
            pending = []
            for number in (first, first + 1):
                data = hashlib.shake_256(f"ess-part-{number}".encode()).digest(PART_SIZE)
                whole.update(data)
                checksums.append(hashlib.md5(data).digest())
                pending.append(pool.submit(send, number, data))
            parts.extend(f.result() for f in pending)

    expected = f'"{hashlib.md5(b"".join(checksums)).hexdigest()}-{PARTS}"'
    # Botocore consumes the final XML, including any error after a 200 header.
    result = clients[1].complete_multipart_upload(
        **args, UploadId=upload, MultipartUpload={"Parts": parts})
    require((result.get("Bucket"), result.get("Key"), result.get("ETag")) ==
            (bucket, KEY, expected), "missing or incorrect multipart completion result")
    pair.event("multipart_completed", parts=PARTS, size=PART_SIZE * PARTS)
    return expected, whole.digest()


def readback(clients, bucket, etag, digest):
    for client in clients:
        head = client.head_object(Bucket=bucket, Key=KEY)
        require((head["ETag"], head["ContentLength"]) == (etag, PARTS * PART_SIZE),
                "multipart HEAD mismatch")
        page = client.list_multipart_uploads(Bucket=bucket)
        require(not page.get("Uploads") and not page.get("IsTruncated"), "dangling upload")
    for client in clients:
        sha = hashlib.sha256()
        with closing(client.get_object(Bucket=bucket, Key=KEY)["Body"]) as stream:
            for chunk in stream.iter_chunks(1024 * 1024):
                sha.update(chunk)
        require(sha.digest() == digest, "multipart content mismatch")


def fixture(index):
    return f"key-{index}", hashlib.shake_256(str(index).encode()).digest(4096)


def memory(pair, phase):
    # Sample the two server cgroups from outside their memory limits.
    for node, group in pair.groups.items():
        counters = dict(line.split() for line in (group / "memory.stat").read_text().splitlines())
        pair.event("memory_sample", node=node, phase=phase,
                   current=int((group / "memory.current").read_text()),
                   **{key: int(counters[key]) for key in
                      ("anon", "file", "inactive_file", "file_dirty", "file_writeback")})


def admission(pair):
    for node in NODE_IDS:
        result = pair.control(node, "admission", timeout=18)
        require(result.returncode == 0, f"missing admission data on {node}")
        counts = json.loads(result.stdout)
        pair.event("admission", node=node, **counts)
        for name in ("s3", "peer"):
            require(counts[name]["rejections"] == 0, f"{node} {name} rejected traffic")


def routing(pair, operation, phase):
    for node in NODE_IDS:
        result = pair.control(node, "routing", operation, timeout=18)
        require(result.returncode == 0, f"routing instrumentation failed on {node}")
        if operation == "report":
            stats = json.loads(result.stdout)
            pair.event("routing_latency", node=node, phase=phase, **stats)
            require(stats["probes"] > 0, "missing routing observations")


def parallel(items, work):
    # Stop the other stream at its next object boundary. An exception in the
    # writer must survive both worker cleanup and concurrent probe failures.
    stop = threading.Event()

    def worker(item):
        try:
            work(item, stop)
        except BaseException:
            stop.set()
            raise

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(worker, items))


def run(pair, count, full=False):
    def measure(phase):
        return capacity.measure(pair, phase) if full else nullcontext()

    def start(backend, bootstrap=False):
        require(not pair.processes, "stop both peers before switching catalogs")
        pair.catalog_backend = backend
        pair.env["ESS_MIRROR_CATALOG_BACKEND"] = backend
        for node in NODE_IDS:
            pair.start(node, bootstrap=bootstrap)
        pair.wait_ready(*NODE_IDS)
        pair.wait_mirrored()

    start("maps", bootstrap=True)
    pair.seed("a")
    clients = [pair.client(node, request_checksum_calculation="when_required") for node in NODE_IDS]
    buckets = [f"catalog-{pair.run_id}-{i}" for i in range(16)]
    for bucket in buckets:
        clients[0].create_bucket(Bucket=bucket)

    def write(bounds, stop):
        first, end = bounds
        budget = Admission(initial_tokens=0)
        for i in range(first, end, 2):
            budget.acquire()
            if stop.is_set():
                return
            key, data = fixture(i)
            clients[i % 2].put_object(Bucket=buckets[i % 16], Key=key, Body=data)
            if i % 1000 == 0:
                pair.event("put_progress", index=i)

    def fill(begin, end):
        parallel([(begin, end), (begin + 1, end)], write)

    # One access key, independent per-server admission. No retry on 503.
    sentinel_key, sentinel = fixture(0)
    # Carry a published map checkpoint and an acknowledged WAL suffix
    # through both opt-in backends with the original identities and roots.
    for backend in ("ordered", "disk"):
        for node in NODE_IDS:
            minimum = pair.journal_index(node)
            require(pair.control_ok(node, "checkpoint", str(minimum)), "pre-switch checkpoint failed")
        value = b"ordered-suffix" if backend == "ordered" else sentinel
        clients[0].put_object(Bucket=buckets[0], Key=sentinel_key, Body=value)
        for node in NODE_IDS:
            pair.stop(node, crash=True)
        start(backend)
        for client in clients:
            require(get(client, buckets[0], sentinel_key) == value, "lost acknowledged suffix")
        pair.event("catalog_switched", backend=backend)

    routing(pair, "attach", "ingest")
    with observe(pair, buckets[0], sentinel):
        with measure("ingest"):
            if full:
                fill(1, capacity.AGED_OBJECTS)
                hashes = capacity.age(pair, fixture)
                fill(capacity.AGED_OBJECTS, count)
            else:
                fill(1, count)
                hashes = [hashlib.sha256(fixture(i)[1]).hexdigest() for i in range(16)]
                require(pair.control_ok("a", "age-scrub", *hashes), "failed to age location records")
        pair.event("catalog_written", objects=count, buckets=len(buckets))
        memory(pair, "loaded")
        with measure("multipart"):
            result = multipart(pair, clients, buckets[0])
            memory(pair, "published")
            readback(clients, buckets[0], *result)
            pair.event("multipart_verified", nodes=NODE_IDS)
        if full:
            with measure("scrub"):
                capacity.verify_scrubs(pair, hashes)
        else:
            pair.wait("fenced scrubs", lambda: pair.control_ok("a", "scrubbed", *hashes))
        pair.event("scrubs_verified", copies=2 * len(hashes))
        with measure("checkpoint"):
            for node in NODE_IDS:
                minimum = pair.journal_index(node)
                require(pair.control_ok(node, "checkpoint", str(minimum)), "checkpoint failed")
                stats = pair.catalog(node)
                pair.event("checkpoint", node=node, **stats)
                require(stats["base_op_number"] >= minimum and stats["rows"] >= count,
                        "incomplete checkpoint")

    if full:
        with measure("idle"):
            capacity.idle(pair)
    admission(pair)
    routing(pair, "report", "before_crash")
    with capacity.recovery_deadline(pair, ready) as (diagnose, late):
        with measure("recovery"):
            if full:
                sentinel = capacity.stale_rejoin(pair, clients, buckets[0], on_timeout=diagnose)
            else:
                for node in NODE_IDS:
                    pair.stop(node, crash=True)
                start("disk")
            memory(pair, "rejoined")
        routing(pair, "attach", "readback")

        def check_all(client, stop):
            budget = Admission()
            for i in range(count):
                budget.acquire()
                if stop.is_set():
                    return
                key, data = fixture(i)
                expected = sentinel if i == 0 else data
                require(get(client, buckets[i % 16], key) == expected, "cold readback mismatch")

        probes = observe(pair, buckets[0], sentinel) if full else nullcontext()
        with measure("readback"), probes:
            readback(clients, buckets[0], *result)
            parallel(clients, check_all)
        memory(pair, "verified")
        admission(pair)
        routing(pair, "report", "readback")
        pair.event("cold_readback_verified", objects_per_peer=count + 1, nodes=NODE_IDS,
                   diagnostic_only=bool(late))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cgroup-parent", type=Path, required=True)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--objects", type=int, default=5500)
    group.add_argument("--capacity", action="store_true",
                       help="28,583 small objects, one multipart, 4,136 jobs and stale rejoin")
    args = parser.parse_args()
    if args.capacity:
        args.objects = capacity.TARGET_OBJECTS - 1
    if args.objects < 16:
        parser.error("need at least one object per bucket")
    with tempfile.TemporaryDirectory(prefix="ess-catalog-") as directory:
        pair = MirrorPair(Path(directory), 90, checkpoints=True, catalog_backend="maps",
                          cgroup_parent=args.cgroup_parent)
        try:
            run(pair, args.objects, args.capacity)
        except Exception as error:
            if isinstance(error, ClientError):
                pair.event("s3_error", operation=error.operation_name,
                           status=error.response["ResponseMetadata"]["HTTPStatusCode"],
                           code=error.response["Error"]["Code"], mirror_reason=mirror_reason(error))
            for node in tuple(pair.processes):
                if pair.processes[node].poll() is None:
                    try:
                        pair.event("failure_catalog", node=node, **pair.catalog(node))
                        result = pair.control(node, "admission", timeout=18)
                        pair.event("failure_admission", node=node, **json.loads(result.stdout))
                        result = pair.control(node, "routing", "report", timeout=18)
                        if result.returncode == 0:
                            pair.event("routing_latency", node=node, phase="failure",
                                       **json.loads(result.stdout))
                    except Exception as failure:
                        pair.event("diagnostics_unavailable", node=node, kind=type(failure).__name__)
            raise
        finally:
            pair.close()
    pair.event("passed", profile="disk-catalog")


if __name__ == "__main__":
    main()
