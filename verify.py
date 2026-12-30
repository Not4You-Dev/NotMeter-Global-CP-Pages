import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import zipfile


BASE = "https://github.com/Not4You-Dev/NotMeter-Global-CP-Pages/releases/download"
CLIENT = "data/client/notmeter-ranking-latest.json"
WEB = "data/web/notmeter-ranking-latest.json"
MANIFEST = "data/global-cp-expanded-v5-manifest.json"
INDEX = "data/notmeter-global-cp-ranking-expanded-v5.json"
MAX_FILE = 64 * 1024 * 1024
MAX_SITE = 1_000_000_000
SHARD = re.compile(r"data/global-cp/v5/(?:(boards|views)/[0-9a-f]{24}|(identities2?)/[0-9a-f]{3}|(details)/[0-9a-f]{2})\.json\.gz")
GROUPS = {
    "files": {"boards": "boards", "aggregateViews": "views", "detailShards": "details",
              "identityShards": "identities"},
    "eventFiles": {"eventBoards": "boards", "eventViews": "views", "eventIdentityShards": "identities2"},
    "additionalEventFiles": {"additionalEventBoards": "boards", "additionalEventViews": "views"},
}
SCHEMAS = {"boards": "board", "views": "view", "details": "details", "identities": "identities",
           "identities2": "identities"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def unique_object(pairs):
    value = dict(pairs)
    require(len(value) == len(pairs), "Repeated JSON field")
    return value


def parse(data):
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique_object)


def revision(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{40}", value) is not None


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def positive(n, maximum):
    return type(n) is int and 0 < n <= maximum


def snapshot_path(record, assets, temporary):
    slot = record["slot"]
    sha = record["sha256"]
    size = record["size"]
    require(slot in ("a", "b") and revision(record["revision"]) and digest(sha)
            and positive(record["generatedAt"], int(time.time()) + 300)
            and positive(size, MAX_SITE + 32 * 1024 * 1024), "Invalid snapshot descriptor")
    parts = record.get("parts", 1)
    require(positive(parts, 32), "Invalid part count")
    archive = (assets or temporary) / f"snapshot-{slot}.zip"

    def download(i):
        suffix = f".{i:03}" if "parts" in record else ""
        part = temporary / f"snapshot-{slot}.zip{suffix}"
        subprocess.run(["curl", "--disable", "--fail", "--silent", "--show-error", "--location",
                        "--proto", "=https", "--proto-redir", "=https", "--connect-timeout", "15",
                        "--max-time", "180", "--retry", "3", "--retry-all-errors", "--retry-max-time", "300",
                        "--max-filesize", str(size), "--output", str(part),
                        f"{BASE}/global-cp-{slot}/snapshot.zip{suffix}?v={sha}"], check=True)
        return part

    if assets is None:
        if "parts" in record:
            with ThreadPoolExecutor(max_workers=4) as pool, archive.open("xb") as out:
                for part in pool.map(download, range(1, parts + 1)):
                    require(positive(part.stat().st_size, size - out.tell()), "Invalid part size")
                    with part.open("rb") as data:
                        shutil.copyfileobj(data, out)
        else:
            download(1)
    require(archive.stat().st_size == size, "Snapshot size mismatch")
    with archive.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == sha, "Snapshot checksum mismatch")
    return archive


def checked(data, size, sha):
    require(positive(size, MAX_FILE) and size == len(data) and digest(sha)
            and hashlib.sha256(data).hexdigest() == sha, "Invalid body size or checksum")
    return data


def document(data, schema, at):
    body = parse(data)
    require(body["schema"] == schema and type(body["generatedAt"]) is int and body["generatedAt"] == at,
            "Mixed schema or generation")
    return body


def validate_index(index, manifest, rev):
    require(index["serviceRegion"] == "WW" and index["version"] == 1
            and index["transport"] == "gzip-shards-v1" and index["identityPrefixLength"] == 3
            and (index["cpMinimum"], index["cpMaximumExclusive"], index["cpStep"]) == (150000, 1000000, 25000),
            "Invalid V5 index")
    if "eventFiles" in manifest:
        require(manifest["eventFiles"] and manifest["secondaryRevision"] == rev
                and index.get("secondaryRevision", rev) == rev, "Wrong secondary revision")
    else:
        require("secondaryRevision" not in manifest and "secondaryRevision" not in index
                and "additionalEventFiles" not in manifest, "Missing secondary catalog")
    references = {}
    for group, fields in GROUPS.items():
        require(all((field in index) == (group in manifest) for field in fields), "Incomplete V5 extension")
        expected = {INDEX} if group == "files" else set()
        for field, folder in fields.items():
            for entry in index.get(field, []):
                path = entry["path"]
                match = SHARD.fullmatch(path)
                require(match and folder in match.groups() and path not in references, "Invalid V5 shard path")
                if folder in ("boards", "views"):
                    require(path.endswith("/" + entry["id"] + ".json.gz"), "Wrong board ID")
                    added = entry["bossKey"].startswith(("global-dramata-normal:", "global-dramata-hard:"))
                    require(added == (group == "additionalEventFiles"), "Wrong Dramata extension")
                references[path] = (folder, entry)
                expected.add(path)
        for item in manifest.get(group, []):
            path = item["path"]
            require(path in expected, "Unexpected or duplicate manifest entry")
            expected.remove(path)
            if path != INDEX:
                ref = references[path][1]
                require(all(ref[key] == item[key] for key in ("size", "sha256", "decodedSize", "decodedSha256")),
                        "Index and manifest disagree")
        require(not expected, "Unlisted V5 reference")
    return references


def verify_shard(data, folder, ref, index):
    checked(data, ref["size"], ref["sha256"])
    require(positive(ref["decodedSize"], MAX_FILE), "Invalid expanded size")
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        raw = stream.read(ref["decodedSize"] + 1)
    checked(raw, ref["decodedSize"], ref["decodedSha256"])
    body = document(raw, f"notmeter-global-cp-{SCHEMAS[folder]}-v1", index["generatedAt"])
    if folder in ("boards", "views"):
        require(all(body[key] == ref[key] for key in ("period", "bossKey", "job", "cpMinimum", "participants"))
                and all(body[key] == index[key] for key in ("weekStart", "weekEnd", "weekPolicy")),
                "Board reference mismatch")
    elif folder == "details" and "external" in body:
        remote = body["external"]
        require(all(remote[key] == index["combatDetails"][key] for key in ("revision", "repository"))
                and remote["path"] == ref["path"].replace("/v5/", "/")
                and digest(remote["sha256"]) and positive(remote["size"], MAX_FILE), "Combat reference mismatch")


def write_file(root, path, data):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb") as out:
        out.write(data)


def verify_snapshot(archive, record, site, current, used):
    rev, at = record["revision"], record["generatedAt"]
    with zipfile.ZipFile(archive) as package:
        entries = package.infolist()
        names = set()
        total = 0
        for info in entries:
            path = info.filename
            require(path == info.orig_filename and path not in names
                    and (path in (CLIENT, WEB, MANIFEST, INDEX) or SHARD.fullmatch(path))
                    and positive(info.file_size, 65536 if path in (CLIENT, WEB) else MAX_FILE)
                    and info.compress_type in (zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED),
                    "Unsafe ZIP entry")
            names.add(path)
            total += info.file_size
        require(total + 1024 <= MAX_SITE, "Snapshot exceeds site size budget")
        publish = current or used + total <= 970_000_000
        destination = site / "g" / rev
        pointer_data = package.read(CLIENT)
        require(pointer_data == package.read(WEB), "Web and client pointers differ")
        pointer = document(pointer_data, "notmeter-global-cp-pages-v1", at)
        cp = pointer["compressedV5"]
        require(set(pointer) == {"schema", "generatedAt", "revision", "compressedV5"}
                and pointer["revision"] == cp["revision"] == rev
                and cp["schema"] == "notmeter-global-cp-compressed-latest-v1"
                and cp["generatedAt"] == at and cp["manifestPath"] == MANIFEST and cp["indexPath"] == INDEX,
                "Invalid V5 pointer")
        manifest_data = checked(package.read(MANIFEST), cp["manifestSize"], cp["manifestSha256"])
        manifest = document(manifest_data, "notmeter-global-cp-manifest-v1", at)
        index_ref, = (entry for entry in manifest["files"] if entry["path"] == INDEX)
        index_data = checked(package.read(INDEX), index_ref["size"], index_ref["sha256"])
        index = document(index_data, "notmeter-global-cp-ranking-v1", at)
        refs = validate_index(index, manifest, rev)
        require(names == {CLIENT, WEB, MANIFEST, INDEX, *refs}, "Snapshot inventory mismatch")
        combat = index.get("combatDetails")
        if combat is not None:
            require(revision(combat["revision"]) and combat["repository"] in
                    ("NotMeter-Global-Combat-2", "NotMeter-Global-Combat")
                    and combat["path"] == "data/global-combat-manifest.json"
                    and positive(combat["size"], MAX_FILE) and digest(combat["sha256"]),
                    "Invalid combat reference")
        if publish:
            write_file(destination, MANIFEST, manifest_data)
            write_file(destination, INDEX, index_data)
        for path, (folder, ref) in refs.items():
            data = package.read(path)
            verify_shard(data, folder, ref, index)
            if publish:
                write_file(destination, path, data)
        print(f"Verified {rev} at {at}: {len(refs)} shards, {total} bytes, pages={publish}", flush=True)
        return ({"revision": rev, "generatedAt": at, "combatRevision": combat["revision"] if combat else None},
                pointer_data, total)


def build(deploy, assets, site):
    current, previous = deploy["current"], deploy["previous"]
    if previous is not None:
        require(previous["slot"] != current["slot"] and previous["revision"] != current["revision"]
                and previous["generatedAt"] < current["generatedAt"], "Invalid generation transition")
    site.mkdir()
    with tempfile.TemporaryDirectory() as folder:
        path = snapshot_path(current, assets, Path(folder))
        active, pointer, total = verify_snapshot(path, current, site, True, 0)
        prior = None
        if previous is not None:
            path = snapshot_path(previous, assets, Path(folder))
            prior, _, _ = verify_snapshot(path, previous, site, False, total)
    write_file(site, ".nojekyll", b"")
    write_file(site, "retention.json", json.dumps({"current": active, "previous": prior}).encode())
    for name in (WEB, CLIENT):
        write_file(site, name, pointer)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--deploy", type=Path, default=Path("deploy.json"))
    parser.add_argument("--assets", type=Path)
    parser.add_argument("--output", type=Path, default=Path("_site"))
    args = parser.parse_args()
    build(parse(args.deploy.read_bytes()), args.assets, args.output)
