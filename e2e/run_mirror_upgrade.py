"""Offline Mirror transition from pinned releases to the proposed OTP release."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import tempfile

from mirror_capacity import stale_rejoin
from run_mirror_acceptance import MirrorPair, NODE_IDS, get, put, require
from run_mirror_catalog import admission, fixture, observe
from s3_hardening_phase1 import Admission


def boot(pair, release, bootstrap):
    require(not pair.processes, "stop both peers before the binary switch")
    pair.release_bin = release / "bin" / "ess"
    for node in NODE_IDS:
        pair.start(node, bootstrap=bootstrap)
    pair.wait_ready(*NODE_IDS)
    pair.wait_mirrored()


def checkpoint(pair):
    for node in NODE_IDS:
        head = pair.journal_index(node)
        require(pair.control_ok(node, "checkpoint", str(head)), "checkpoint failed")
        if pair.catalog_backend:
            status = pair.catalog(node)
            pair.event("checkpoint", node=node, **status)
            require(status["base_op_number"] >= head, "checkpoint below target")


def send_part(client, args, upload, number, data):
    result = client.upload_part(**args, UploadId=upload, PartNumber=number, Body=data)
    require(result["ETag"] == f'"{hashlib.md5(data).hexdigest()}"', "part ETag mismatch")
    return {"ETag": result["ETag"], "PartNumber": number}


def verify_upload(clients, args, expected, body):
    for client in clients:
        check = client.head_object(**args)
        require((check["ETag"], check["ContentLength"]) == (expected, len(body)), "bad HEAD")
        page = client.list_multipart_uploads(Bucket=args["Bucket"])
        require(not page.get("Uploads") and not page.get("IsTruncated"), "upload still pending")
        require(get(client, args["Bucket"], args["Key"]) == body, "multipart bytes mismatch")
        require(get(client, args["Bucket"], "suffix") == b"last-ack", "lost WAL suffix")


def exercise(pair, old, candidate, anchored):
    count = 128
    pair.event("upgrade_start", source=old.name, anchored=anchored)
    boot(pair, old, True)
    pair.seed("a")
    clients = [pair.client(n, request_checksum_calculation="when_required") for n in NODE_IDS]
    a, b = clients
    bucket = "upgrade-" + pair.run_id
    a.create_bucket(Bucket=bucket)
    budget = Admission()
    for i in range(count):
        budget.acquire()
        put(clients[i % 2], bucket, *fixture(i))
    args = dict(Bucket=bucket, Key="spanning.bin")
    upload = a.create_multipart_upload(**args)["UploadId"]
    before = hashlib.shake_256(b"old").digest(6 * 1024**2)
    after = hashlib.shake_256(b"new").digest(2 * 1024**2)
    first = send_part(a, args, upload, 1, before)
    if anchored:
        checkpoint(pair)
    admission(pair)
    put(b, bucket, "suffix", b"last-ack")
    for node in NODE_IDS:
        pair.stop(node, crash=True)

    pair.env.update(ESS_MIRROR_CATALOG_BACKEND="disk", ESS_MIRROR_CHECKPOINT_ENABLED="true")
    pair.catalog_backend = "disk"
    boot(pair, candidate, False)
    for client in clients:
        require(get(client, bucket, "suffix") == b"last-ack", "missing old WAL suffix")
    with observe(pair, bucket, fixture(0)[1]):
        second = send_part(b, args, upload, 2, after)
        result = b.complete_multipart_upload(
            **args, UploadId=upload, MultipartUpload={"Parts": [first, second]})
        digests = hashlib.md5(before).digest() + hashlib.md5(after).digest()
        expected = f'"{hashlib.md5(digests).hexdigest()}-2"'
        require((result["Bucket"], result["Key"], result["ETag"]) ==
                (bucket, args["Key"], expected), "incorrect final XML")
        verify_upload(clients, args, expected, before + after)
        checkpoint(pair)
    admission(pair)
    latest = stale_rejoin(pair, clients, bucket)

    def check(client):
        tokens = Admission()
        for i in range(count):
            tokens.acquire()
            key, value = fixture(i)
            require(get(client, bucket, key) == (latest if i == 0 else value), "bad cold read")

    with observe(pair, bucket, latest):
        verify_upload(clients, args, expected, before + after)
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(check, clients))
    admission(pair)
    pair.event("upgrade_verified", source=old.name, anchored=anchored, objects_per_peer=count + 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cgroup-parent", type=Path, required=True)
    parser.add_argument("--images", type=Path, required=True)
    args = parser.parse_args()
    legacy, previous, candidate = (args.images / name for name in ("old", "previous", "candidate"))
    require((legacy / "lib/concord-3.3.1").is_dir() and
            (previous / "lib/concord-3.4.0").is_dir() and
            (candidate / "lib/concord-3.4.1").is_dir(),
            "unexpected Concord versions in ESS releases")
    for old, anchored, backend in ((legacy, False, None), (legacy, True, None),
                                   (previous, True, "disk")):
        with tempfile.TemporaryDirectory(prefix="ess-upgrade-") as root:
            pair = MirrorPair(Path(root), 90, checkpoints=anchored, catalog_backend=backend,
                              cgroup_parent=args.cgroup_parent)
            pair.env["ESS_SCRUB_ENABLED"] = "true"
            try:
                exercise(pair, old, candidate, anchored)
            finally:
                pair.close()
    pair.event("passed", profile="mirror-upgrade")


if __name__ == "__main__":
    main()
