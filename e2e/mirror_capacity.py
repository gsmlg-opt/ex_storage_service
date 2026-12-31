"""Observations outside both cgroups for the optional #37 catalog fixture."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import threading
import time

from run_mirror_acceptance import (NODE_IDS, NODE_LIMIT, assert_missing, check_stale_start,
                                   get, require)

TARGET_OBJECTS = 28_584
AGED_OBJECTS = 2_068


def counters(path):
    return {key: int(value) for key, value in
            (line.split() for line in path.read_text().splitlines())}


def leaf_sample(group):
    # Gaoxy's clean inactive-file credit at a leaf. This is an estimate.
    # Host pressure, ancestors and in-flight reservations may reduce it.
    stats = counters(group / "memory.stat")
    current = int((group / "memory.current").read_text())
    inactive = stats["inactive_file"]
    credit = 0
    if 0 <= inactive <= stats["file"] <= current:
        credit = max(0, inactive - stats["file_dirty"] - stats["file_writeback"])
    free = max(0, NODE_LIMIT - current + credit)
    return dict(current=current, credit=credit, leaf_free=free,
                after_reserve=free - max(16 * 1024**2, NODE_LIMIT // 20),
                **{key: stats[key] for key in
                   ("anon", "file", "inactive_file", "file_dirty", "file_writeback")})


@contextmanager
def measure(pair, phase):
    require(set(pair.groups) == set(NODE_IDS), "two memory cgroups required")
    stop = threading.Event()

    def sample():
        count = 0
        lowest = {}
        peak_anon = dict.fromkeys(NODE_IDS, 0)
        while True:
            for node, group in pair.groups.items():
                row = leaf_sample(group)
                peak_anon[node] = max(peak_anon[node], row["anon"])
                if node not in lowest or row["leaf_free"] < lowest[node]["leaf_free"]:
                    lowest[node] = row
            count += 1
            if stop.wait(0.25):
                break
        for node, row in lowest.items():
            pair.event("leaf_headroom", phase=phase, node=node, samples=count,
                       peak_sampled_anon=peak_anon[node], **row)

    with ThreadPoolExecutor(1) as pool:
        result = pool.submit(sample)
        try:
            yield
        finally:
            stop.set()
            result.result()


def idle(pair):
    def cpu():
        return {n: counters(group / "cpu.stat")["usage_usec"] for n, group in pair.groups.items()}

    pair.wait_mirrored()
    before = cpu()
    started = time.monotonic()
    time.sleep(40)
    after = cpu()
    elapsed = time.monotonic() - started
    for node in NODE_IDS:
        percent = (after[node] - before[node]) / (elapsed * 10_000)
        pair.event("idle", node=node, seconds=elapsed, percent_one_core=percent)
        require(0 <= percent < 90, f"idle CPU saturation on {node}")
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored()


def age(pair, fixture):
    hashes = [hashlib.sha256(fixture(i)[1]).hexdigest() for i in range(AGED_OBJECTS)]
    for index in range(0, len(hashes), 64):
        require(pair.control_ok("a", "age-scrub", *hashes[index:index+64]),
                f"failed to age locations at {index}")
    pair.event("aged", copies=2 * len(hashes))
    return hashes


def verify_scrubs(pair, hashes):
    # Allow the normal dispatcher to drain. Keep client and RPC deadlines unchanged.
    deadline = time.monotonic() + 3600
    while True:
        result = pair.control("a", "scrub-progress", *hashes)
        require(result.returncode == 0, "could not verify fenced jobs")
        row = json.loads(result.stdout)
        pair.event("scrub_progress", **row)
        require(row["failed"] == 0 and row["expected"] == 2 * len(hashes), "scrub job failure")
        if row["completed"] == row["seen"] == row["expected"]:
            return
        require(time.monotonic() < deadline, "incomplete scrub backlog")
        time.sleep(15)


def stale_rejoin(pair, clients, bucket):
    a, b = clients
    key = "key-0"
    new_value = b"survivor commit after catalog checkpoint"
    pair.stop("a", crash=True)
    pair.wait_ready("b")
    previous = pair.journal_index("b")
    b.put_object(Bucket=bucket, Key=key, Body=new_value)
    head = pair.journal_index("b")
    require(head > previous and pair.control_ok("b", "checkpoint", str(head)),
            "survivor checkpoint missing")
    status = pair.catalog("b")
    pair.event("survivor_checkpoint", prior_index=previous, **status)
    require(status["base_op_number"] >= head, "stale peer still inside retained suffix")
    pair.stop("b", crash=True)
    pair.start("a")
    check_stale_start(pair, a, bucket)
    pair.start("b")
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored(leader="b")
    pair.wait_repair("a", new_value)
    for client in clients:
        require(get(client, bucket, key) == new_value, "survivor value missing after rejoin")
        assert_missing(client, bucket, "stale-write")
    pair.event("stale_rejoin_verified", minimum_base=head)
    return new_value
