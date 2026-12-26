#!/usr/bin/env python3
"""Verify that the exact amd64 and arm64 release manifests can form an ESS mirror."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import urllib.error
import urllib.request
import uuid

import boto3
from botocore.config import Config


DATA_ROOT = "/data"
SCRUB_PROBE = Path(__file__).resolve().parents[2] / "e2e/scripts/mirror_scrub_probe.exs"
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def docker(*args, env=None, check=True, timeout=90):
    return subprocess.run(["docker", *args], env=env, check=check, timeout=timeout,
                          stdout=subprocess.PIPE, text=True).stdout.strip()


def start_node(network, name, arch, image, shared, cleanup):
    platform = f"linux/{arch}"
    if shared["ESS_CLUSTER_BOOTSTRAP"] == "true":
        docker("pull", "--platform", platform, image, timeout=240)
    actual_platform = docker("image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", image)
    if actual_platform != platform:
        raise RuntimeError(f"{arch} manifest resolved to {actual_platform}")
    host = f"{arch}.ess"
    env = dict(shared, ESS_NODE_ID=arch, RELEASE_NODE=f"ess@{host}",
               ESS_INTERNAL_ADVERTISED_URL=f"http://{host}:9100")
    env_args = [part for key in env for part in ("--env", key)]
    docker("create", "--name", name, "--platform", platform, "--network", network,
           "--network-alias", host, "--hostname", host, "--publish", "127.0.0.1::9000",
           "--volume", f"{name}-data:{DATA_ROOT}",
           *env_args, image, env=dict(os.environ, **env))
    cleanup.callback(docker, "rm", "--force", "--volumes", name)
    docker("start", name)
    return "http://" + docker("port", name, "9000/tcp")


def wait_ready(nodes, urls):
    status = ('case Concord.Engine.Mirror.status([]) do '
              '{:ok, %{state: :mirrored, armed: true, peer_armed: true}} -> '
              'IO.puts("ESS_IMAGE_MIRRORED"); _ -> :wait end')
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        ready = []
        for node, url in zip(nodes, urls):
            if docker("inspect", "--format", "{{.State.Running}}", node) != "true":
                raise RuntimeError(f"Mirror member {node} exited during startup")
            try:
                with HTTP.open(url + "/health/ready", timeout=3) as response:
                    if response.status == 200:
                        ready.append(node)
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
        if ready == nodes and all(
            "ESS_IMAGE_MIRRORED" in docker("exec", node, "/app/bin/ess", "rpc", status,
                                           check=False, timeout=30).splitlines()
            for node in nodes
        ):
            return
        time.sleep(1)
    raise RuntimeError("Both members must be ready and report a healthy mirror pair")


def seed(node):
    docker("exec", node, "/app/bin/ess", "rpc",
           "alias ExStorageService.IAM.{AccessKey, Policy, User}; "
           '{:ok, user} = User.create_user("image-smoke"); '
           '{:ok, policy} = Policy.create_policy("image-smoke", Policy.full_access_statements()); '
           ":ok = Policy.attach_policy(user.id, policy.id); "
           "case AccessKey.create_fixed_access_key(user.id, "
           'System.fetch_env!("MIRROR_SMOKE_ACCESS_KEY"), System.fetch_env!("MIRROR_SMOKE_SECRET_KEY")) '
           'do {:ok, _} -> :ok; _ -> raise "Could not seed mirror smoke IAM" end')


def verify_pair(nodes, urls, access_key, secret_key, bootstrap):
    clients = [
        boto3.client("s3", endpoint_url=url, region_name="us-east-1",
                     aws_access_key_id=access_key, aws_secret_access_key=secret_key,
                     config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                   retries={"total_max_attempts": 1}, connect_timeout=3,
                                   read_timeout=30, proxies={}))
        for url in urls
    ]
    bucket = "mixed-image-smoke"
    if bootstrap:
        seed(nodes[0])
        clients[0].create_bucket(Bucket=bucket)
    objects = {}
    for arch, writer in zip(("amd64", "arm64"), clients):
        objects[arch] = f"Signed mirror image smoke from {arch}".encode()
        if bootstrap:
            writer.put_object(Bucket=bucket, Key=arch, Body=objects[arch])
    for key, payload in objects.items():
        verify_object(nodes, clients, bucket, key, payload)

    if not bootstrap:
        verify_maintenance(nodes, urls, clients, bucket, objects["amd64"])


def verify_object(nodes, clients, bucket, key, payload):
    digest = hashlib.sha256(payload).hexdigest()
    path = f"{DATA_ROOT}/cas/objects/sha256/{digest[:2]}/{digest[2:]}"
    for node, reader in zip(nodes, clients):
        if docker("exec", node, "sha256sum", path).split()[0] != digest:
            raise RuntimeError(f"Acknowledged {key} object failed CAS verification on {node}")
        with reader.get_object(Bucket=bucket, Key=key)["Body"] as body:
            if body.read() != payload:
                raise RuntimeError(f"{node} did not return the acknowledged {key} body")


def verify_maintenance(nodes, urls, clients, bucket, payload):
    digest = hashlib.sha256(payload).hexdigest()
    source = SCRUB_PROBE.read_text()

    def probe(action):
        expression = (f'if ({source}).("{action}", "{digest}", ["amd64", "arm64"]), '
                      'do: IO.puts("ESS_SCRUB_OK")')
        return "ESS_SCRUB_OK" in docker("exec", nodes[0], "/app/bin/ess", "rpc", expression).splitlines()

    if not probe("age-scrub"):
        raise RuntimeError("Could not age the two synthetic image replicas")
    multipart = complete_multipart(clients, bucket)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        for url, reader in zip(urls, clients):
            with HTTP.open(url + "/health/ready", timeout=3) as response:
                if response.status != 200:
                    raise RuntimeError("Mixed mirror lost readiness during scrub")
            with reader.get_object(Bucket=bucket, Key="amd64")["Body"] as body:
                if body.read() != payload:
                    raise RuntimeError("Mixed mirror lost the object being scrubbed")
        if probe("scrubbed"):
            verify_object(nodes, clients, bucket, "multipart", multipart)
            return
        time.sleep(1)
    raise RuntimeError("Both image replicas must complete their fenced scrubs")


def complete_multipart(clients, bucket):
    key = "multipart"
    bodies = [b"m" * (5 * 1024 * 1024), b"mixed mirror after cold restart"]
    upload_id = clients[0].create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts = []
    for number, (client, body) in enumerate(zip(clients, bodies), start=1):
        result = client.upload_part(Bucket=bucket, Key=key, UploadId=upload_id,
                                    PartNumber=number, Body=body)
        parts.append({"PartNumber": number, "ETag": result["ETag"]})
    result = clients[1].complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=upload_id, MultipartUpload={"Parts": parts})
    digest = hashlib.md5(b"".join(hashlib.md5(body).digest() for body in bodies)).hexdigest()
    if result.get("ETag") != f'"{digest}-2"':
        raise RuntimeError("Mixed-architecture completion returned an invalid multipart ETag")
    return b"".join(bodies)


def smoke(images, output):
    name = "ess-image-mirror-" + uuid.uuid4().hex
    nodes = [f"{name}-{arch}" for arch in images]
    access_key = f"AKIA{secrets.token_hex(8).upper()}"
    secret_key = secrets.token_hex(20)
    shared = dict(ESS_MODE="mirror", ESS_DATA_ROOT=DATA_ROOT, ESS_CLUSTER_NAME=name,
                  ESS_CLUSTER_MEMBERS="amd64=ess@amd64.ess,arm64=ess@arm64.ess",
                  ESS_S3_AUTH_ENABLED="true",
                  ESS_INTERNAL_BIND="0.0.0.0",
                  ESS_INTERNAL_SECRET=secrets.token_hex(32), ESS_MASTER_KEY=secrets.token_hex(32),
                  RELEASE_DISTRIBUTION="name", RELEASE_COOKIE=secrets.token_hex(24),
                  ERL_FLAGS="+S 2:2 +SDcpu 1 +SDio 1", MIRROR_SMOKE_ACCESS_KEY=access_key,
                  MIRROR_SMOKE_SECRET_KEY=secret_key)
    with ExitStack() as cleanup:
        docker("network", "create", name)
        cleanup.callback(docker, "network", "rm", name)
        for node in nodes:
            docker("volume", "create", f"{node}-data")
            cleanup.callback(docker, "volume", "rm", f"{node}-data")
        # Recreate both containers on the same independent roots and identities.
        # Only the first, empty pair may bootstrap or create IAM credentials.
        for bootstrap in (True, False):
            shared["ESS_CLUSTER_BOOTSTRAP"] = str(bootstrap).lower()
            with ExitStack() as containers:
                urls = []
                try:
                    for node, (arch, image) in zip(nodes, images.items()):
                        urls.append(start_node(name, node, arch, image, shared, containers))
                    wait_ready(nodes, urls)
                    verify_pair(nodes, urls, access_key, secret_key, bootstrap)
                    if bootstrap:
                        docker("stop", "--time", "30", *nodes)
                        for node in nodes:
                            if docker("inspect", "--format", "{{.State.ExitCode}}", node) != "0":
                                raise RuntimeError(f"{node} failed to stop cleanly before rejoin")
                except Exception:
                    for node in nodes[:len(urls)]:
                        print(docker("logs", "--tail", "80", node, check=False), flush=True)
                    raise
    output.write_text(json.dumps({"images": images, "readiness": 200,
                                 "cold_restart": True, "verified_multipart": list(images),
                                 "verified_scrubs": list(images),
                                 "mirror": "mirrored", "verified_s3_writes": list(images)}, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--amd64", required=True)
    parser.add_argument("--arm64", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    smoke({"amd64": args.amd64, "arm64": args.arm64}, args.output)


if __name__ == "__main__":
    main()
