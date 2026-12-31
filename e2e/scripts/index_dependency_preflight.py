"""Admit only source-reviewed, diagnostically verified A28 dependencies.

This gate permits the unchanged expensive workload; it does not certify A28.
Future releases require source/API review and fresh minimal/production probes.
"""
import hashlib
import pathlib
import re
import sys


PACKAGES = ("concord", "viewstamped_replication", "ex_turso")
VERIFIED_VERSION = "3.4.1"
# Hex inner/package checksums for the independently verified published cohort.
VERIFIED_CHECKSUMS = {
    "concord": (
        "d556bc14ad634f716bbcf756d0487bd2689e36af6d709d5d6c0c93f55f4596c8",
        "27253530f7a16377fa663ab0a2fcab2ddeb28c7b0faf37040f38eebc0271ade5"),
    "viewstamped_replication": (
        "cb3c32c844b15900db2896d65f5fe86f2f2a48f03a7fdcb679ecb99ffd7e6273",
        "e6e878b22510799cdf5a2e722619c7746556f41faa54ff5238f140b9530b3691"),
    "ex_turso": (
        "7219ad01802432ad0ebbbd38cbc295f6aa730a74e55f79af7d40f6c4db514b5c",
        "c7f837190242c8ebfa586dda431e7dadf4ec9d03b275f0ce3fe8ae06dc85db19"),
}
VERIFIED_SOURCES = {
    "concord/lib/concord/engine/mirror.ex":
        "ef34ee17012806c9a0602980bc5fbbd00a0a6e2783153f727548865f5c39466e",
    "concord/lib/concord/engine/mirror/checkpoint.ex":
        "f4cb131af4f3b174e5434012492eda9e5a8feded33729c6545aa11d8827edd7c",
    "concord/lib/concord/engine/mirror/coordinator.ex":
        "c1e6779c1b44e5631e732605b3721516b0713a009563f9763487cfb0351b20bd",
    "concord/lib/concord/engine/mirror/journal.ex":
        "47273786181cc7019574ecaa52432a3ad0dd5165dd56b2be847125969c039d7a",
    "concord/lib/concord/engine/mirror/replica.ex":
        "170b66bf245e4d56df80f179e0cd0f5cfcda7afc140ca3be58e4a10cb21269f3",
    "concord/lib/concord/engine/mirror/transfer.ex":
        "a107952464b66450ce5c75964e72848bfa3ad33a659f7c269566e13b054ea6e6",
    "viewstamped_replication/lib/viewstamped_replication/storage/checkpoint_stream.ex":
        "5fe9fb2495aa3881c6eeeda081d7dc4ab57b290a7fc7b35237270ad04e63834c",
    "viewstamped_replication/lib/viewstamped_replication/storage/generation.ex":
        "bfa2dec875dd661e4fa8f28f12034bc84eb540f45e44a599cf0f1fd5f3965c0a",
    "viewstamped_replication/lib/viewstamped_replication/replica.ex":
        "bb62a681344538fee05a357082d0e87721deb5a3614c1344f07b4e2aa4e16541",
    "viewstamped_replication/lib/viewstamped_replication/protocol.ex":
        "14b79d1bbbe8423398bb69a33cbd2d6a8d350457ab8cee69df18b995f4544f4e",
    "viewstamped_replication/lib/viewstamped_replication/protocol/state.ex":
        "b97e99e709823e37d243b22e7203398eb9f5302ec2e1c4e266f8d4be26d12142",
    "viewstamped_replication/lib/viewstamped_replication/log.ex":
        "26e992fcad95826b75ca5beeb1adc0acc9a2e223904e68142696b4ce45d34a87",
    "viewstamped_replication/lib/viewstamped_replication/log/indexed.ex":
        "2d3b160486489a6b73ce7d4d1076abffaa902ef896230f67b625f423bee49164",
    "viewstamped_replication/lib/viewstamped_replication/storage/memory.ex":
        "241e2d793ac385c8b3a92d5e88b59f9a05ee65f41bf2a62404fa8213813d850e",
    "viewstamped_replication/lib/viewstamped_replication/storage/file.ex":
        "f8abb5c1e618672123406a06ae7dbd3e02853f8e2fbf5fb606f5814e56085602",
    "concord/lib/concord/state_machine/core.ex":
        "d8073666d4e497d591ff0e1615809d7babea33b9fe7bdd10571c0b1ac4dc67f5",
    "concord/lib/concord/state_machine/core/catalog.ex":
        "46cf907c388567c8afec92b5323d8d554792baadebb0c25506d650f799685965",
    "concord/lib/concord/engine/vsr/state_machine.ex":
        "6f83999ab0283639fd8f8265b0d89f67b8898d9678e17d9af650674a2c823f78",
    "concord/lib/concord/state_machine.ex":
        "3ac6dce6fc70e3bf36596eceec52ebe515f71707cd6602143a68cc95fe981738",
    "concord/lib/concord/state_machine/observer.ex":
        "94163dfe4af66ac0ab717e5d03382c50a5c1f05305de9f7ffbd9de53ecb3bb41",
    "concord/lib/concord/engine/turso.ex":
        "4504408f58f34f54f246e0a6a73e0e6b4cbc4f4256501612688b3b40829f889e",
    "concord/lib/concord/turso/migrations.ex":
        "a21d0fd21a8eb10ba144494b435b4982a54cfaa840732efac60dd66e2ab4e7de",
    "concord/lib/concord/turso/codec.ex":
        "de4a0dbc3983432d6a10d2f79db1ca11845d3bb1ac52326145d32e885fc1f34d",
    "concord/lib/concord/kv.ex":
        "1a51351c55712fe8d16f745ecc04ead8cbb2ac090318eddf468865c199e58145",
    "concord/lib/concord/turso.ex":
        "91c61bc854035cd1435ef0d1c7e76f996274be41271a086f1ab7ee7fca55e34b",
    "concord/lib/concord/turso/prefix_replacement.ex":
        "b73db7a5da053c4118c771c7d88b5fcf7d3b64e06ab4f36d3f814057efae4829",
    "concord/lib/concord/engine/vsr.ex":
        "9d19de390234847c8ee885a3ee64939dc111078a650af43e01e3d190d85095e6",
    "concord/lib/concord/deadline.ex":
        "e64b777fb4749016e8bacc4354728bbead16e31d0c7218d019b9b6b1a9d34e72",
    "concord/lib/concord/command_schema.ex":
        "15b17e48e67e0f1b9e216269f1a26b1b7bc8126d2b31fa9282b291ba2606664e",
    "concord/lib/concord/command_envelope.ex":
        "9b334d24522585a8467bde86ba77a7fba7116f8cd2ec0b7ac0fd8bf6254f5a1c",
    "concord/lib/concord/turso/list_queue.ex":
        "5f6f02131b70de1ecb81d658a361f097a7710cdba712f2ed0b24089257d53d68",
    "concord/lib/concord/turso/bulk_put.ex":
        "68ebd7321c95526d82d8a3aebed53e0a1ea4625a205ec7a574334d4ad447eb41",
    "concord/lib/concord/turso/conditional_put.ex":
        "b4d66c8dbad2f663da779e7f5c082b2d1a71c069d6b0b5d630cc3b134ce4154a",
    "concord/lib/concord/compression.ex":
        "231918f309e27e3c1f55b8872556bb0da070fb5b722079ad77325118c6794358",
    "concord/lib/concord/turso/cas_admission.ex":
        "806a677251ebf3cb70976a38c32d3ebed662ca6ba5e0c9b2df126948f2df9f47",
}


def blocker(lock, dependencies_root=pathlib.Path("deps")):
    versions = {}
    checksums = {}
    for package in PACKAGES:
        entries = re.findall(rf'^\s*"{package}":\s*(.+?)\s*$', lock, re.MULTILINE)
        if len(entries) != 1:
            return f"Cannot identify one locked {package} release; refusing unverified index workload."
        entry = re.fullmatch(
            rf'\{{:hex, :{package}, "([^"]+)", "([0-9a-f]{{64}})", '
            rf'\[:mix\], \[.*\], "hexpm", "([0-9a-f]{{64}})"\}},?', entries[0])
        if entry is None:
            return f"Cannot validate locked {package} Hex metadata; refusing unverified index workload."
        versions[package], inner, outer = entry.groups()
        checksums[package] = (inner, outer)

    if set(versions.values()) == {"3.1.4"}:
        return ("BLOCKED A28: gsmlg-dev/concord#101 (singleton read history traversal) "
                "and #102 (atomic transaction full-state materialization), reproduced on "
                "coordinated 3.1.4. No 10k/100k acceptance run is valid yet.")
    if set(versions.values()) == {"3.1.3"}:
        return "BLOCKED A28: gsmlg-dev/concord#99 and #100; coordinated 3.1.3 is not admissible."
    if set(versions.values()) == {"3.1.5"}:
        return ("BLOCKED A28: gsmlg-dev/concord#104 (singleton write history traversal); "
                "coordinated 3.1.5 is not admissible.")
    if set(versions.values()) == {"3.1.11"}:
        return ("BLOCKED A28: gsmlg-dev/concord#112 (multi-voter read history rebuilding); "
                "coordinated 3.1.11 is not admissible.")
    if set(versions.values()) == {"3.1.15"}:
        return ("BLOCKED A28: gsmlg-dev/concord#119 (periodic VSR statistics traverse the store); "
                "coordinated 3.1.15 is not admissible.")
    if set(versions.values()) != {VERIFIED_VERSION}:
        return (f"Unvalidated index dependency versions {versions}; require released upstream fixes "
                "for gsmlg-dev/concord#101/#102/#104/#105/#106/#112/#119, source/API review and both diagnostic probes "
                "before updating this gate. Refusing expensive acceptance workload.")

    for package in PACKAGES:
        if checksums[package] != VERIFIED_CHECKSUMS[package]:
            return f"Unverified {package} {VERIFIED_VERSION} Hex checksums; refusing index workload."
    for relative, expected in VERIFIED_SOURCES.items():
        try:
            actual = hashlib.sha256((pathlib.Path(dependencies_root) / relative).read_bytes()).hexdigest()
        except OSError:
            return f"Cannot read reviewed dependency source {relative}; refusing index workload."
        if actual != expected:
            return f"Modified or unverified dependency source {relative}; refusing index workload."
    return None


def main():
    try:
        reason = blocker(pathlib.Path("mix.lock").read_text())
    except OSError as error:
        reason = f"Cannot read mix.lock: {error}; refusing index workload."
    if reason:
        print(reason, file=sys.stderr)
        return 1
    print(f"Verified Concord/VSR/ExTurso {VERIFIED_VERSION}; entering the unchanged A28 workload, not acceptance.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
