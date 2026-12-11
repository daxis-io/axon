# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3==1.43.110", "pyarrow==22.0.0"]
# ///
"""Disposable loopback MinIO fixture. Its credentials never leave this process and MinIO."""
import base64
import json
import os
import secrets
from pathlib import Path
from contextlib import contextmanager
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

REV = "8d52f15dfd303e1dec500afc5fd4d3cc29d414e2"
BASE = "apps/axon-web/tests/fixtures/canonical-checkpoint-v2-parquet-sidecar-tail/"
BUCKET = "axon-private-project"
PREFIX = "orders/"


def git(*args):
    return subprocess.check_output(["git", *args])


def serve(endpoint, user, password):
    store = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=user,
                         aws_secret_access_key=password, region_name="us-east-1",
                         config=Config(s3={"addressing_style": "path"}, retries={"total_max_attempts": 1}))
    for _ in range(100):
        try:
            store.create_bucket(Bucket=BUCKET)
            break
        except EndpointConnectionError:
            time.sleep(0.1)
        except ClientError as error:
            if error.response["Error"]["Code"] != "XMinioServerNotInitialized":
                raise
            time.sleep(0.1)
    else:
        raise RuntimeError("MinIO failed to initialize")
    root = BASE + "table/"
    paths = git("ls-tree", "--full-tree", "-r", "--name-only", REV, "--", ":(top)" + root).decode().splitlines()
    keys = [p.removeprefix(root) for p in paths]
    scale = None
    if sys.argv[1:] == ["--scale"]:
        from scale_fixture import build, oracle as scale_oracle
        objects, removed_key, scale = build(keys, root, lambda path: git("show", REV + ":" + path))
        oracle = scale_oracle()
        keys = list(objects)
        for key, contents in objects.items():
            store.put_object(Bucket=BUCKET, Key=PREFIX + key, Body=contents)
        del objects
    else:
        assert not sys.argv[1:]
        for path, key in zip(paths, keys, strict=True):
            store.put_object(Bucket=BUCKET, Key=PREFIX + key, Body=git("show", REV + ":" + path))
        tail = "_delta_log/00000000000000000008.json"
        store.copy_object(Bucket=BUCKET, Key=PREFIX + tail,
                          CopySource={"Bucket": BUCKET, "Key": PREFIX + "_delta_log/00000000000000000006.json"})
        keys.append(tail)
        removal = git("show", REV + ":" + root + "_delta_log/00000000000000000006.json")
        removed_key = urllib.parse.unquote(json.loads(removal)["remove"]["path"])
        oracle = json.loads(git("show", REV + ":" + BASE + "independent-oracle.json"))

    def visible(key, version, scope):
        if key not in keys:
            return False
        if scope == "table":
            return True
        if scope != "snapshot":
            return False
        if key.startswith("_delta_log/"):
            return int(key.rsplit("/", 1)[-1][:20]) <= version
        if scale:
            return key in scale["activeData"][str(version)]
        return version == 7 or key != removed_key

    denied = []
    for suffix in ["?list-type=2", "/" + urllib.parse.quote(PREFIX + next(k for k in keys if "%" in k))]:
        try:
            urllib.request.urlopen(endpoint + "/" + BUCKET + suffix).close()
        except urllib.error.HTTPError as exc:
            assert exc.code == 403
            denied.append(exc.code)
        else:
            raise ValueError("Anonymous access succeeded")
    # Botocore records the URL as sent (with percent encoded keys). Keep only its path.
    storage_requests = []
    def record_request(request, **_):
        storage_requests.append({"method": request.method, "encodedPath": urllib.parse.urlsplit(request.url).path})
    def record_response(http_response, **_):
        storage_requests[-1].update(status=http_response.status_code, bodyBytes=(
            0 if storage_requests[-1]["method"] == "HEAD" else int(http_response.headers["content-length"])
        ))
    store.meta.events.register("before-send.s3.*", record_request)
    store.meta.events.register("after-call.s3.*", record_response)
    print(json.dumps({"minio": subprocess.check_output(["minio","--version"],text=True).splitlines()[0], "anonymousStatus": denied, "fixtureRevision": REV, "oracle": oracle, "scale": scale}), flush=True)
    for line in sys.stdin:
        try:
            req = json.loads(line)
            op, path = req["op"], req["path"]
            version = req["version"]
            assert version in (6, 7)
            if op != "list" and not visible(path, version, req["scope"]):
                print(json.dumps({"denied": True}), flush=True)
                continue
            if op == "list":
                assert path == "_delta_log/"
                objects = []
                # Small pages force the broker to follow actual S3 continuation tokens.
                for page in store.get_paginator("list_objects_v2").paginate(
                    Bucket=BUCKET, Prefix=PREFIX + path, PaginationConfig={"PageSize": 2}
                ):
                    for o in page.get("Contents", []):
                        objects.append({"path": o["Key"].removeprefix(PREFIX), "sizeBytes": o["Size"], "etag": o["ETag"]})
                assert sorted(o["path"] for o in objects) == sorted(k for k in keys if k.startswith(path))
                result = {"objects": [o for o in objects if visible(o["path"], version, req["scope"])]}
            elif op == "head":
                o = store.head_object(Bucket=BUCKET, Key=PREFIX + path)
                result = {"path": path, "sizeBytes": o["ContentLength"], "etag": o["ETag"]}
            elif op == "range":
                o = store.get_object(Bucket=BUCKET, Key=PREFIX + path, Range=f"bytes={req['start']}-{req['end']-1}")
                with o["Body"] as body:
                    contents = body.read()
                    assert len(contents) == req["end"] - req["start"] == storage_requests[-1]["bodyBytes"]
                    result = {"bytes": base64.b64encode(contents).decode(),
                              "range": o["ContentRange"], "etag": o["ETag"]}
            else:
                raise ValueError("Unknown storage operation")
            result["storageRequests"] = storage_requests
            print(json.dumps(result), flush=True)
            storage_requests.clear()
        except Exception as err:
            print(json.dumps({"error": type(err).__name__}), flush=True)


@contextmanager
def storage_volume(directory):
    # MinIO requires a percentage of its volume to remain free. Keep small local trials
    # independent of APFS host occupancy, without allocating a large physical file.
    if sys.platform != "darwin":
        yield directory
        return
    image = Path(directory) / "fixture.sparseimage"
    mount = Path(directory) / "volume"
    mount.mkdir()
    subprocess.run(["hdiutil", "create", "-quiet", "-size", "2g", "-type", "SPARSE",
                    "-fs", "HFS+", "-volname", "Axon fixture", str(image)], check=True)
    subprocess.run(["hdiutil", "attach", "-quiet", "-nobrowse", "-mountpoint", str(mount), str(image)], check=True)
    try:
        yield str(mount)
    finally:
        subprocess.run(["hdiutil", "detach", "-quiet", str(mount)], check=True)


if __name__ == "__main__":
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    user, password = secrets.token_hex(12), secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="axon-private-delta-") as temp, storage_volume(temp) as data:
        proc = subprocess.Popen(["minio", "server", data, "--address", f"127.0.0.1:{port}",
                                 "--console-address", "127.0.0.1:0"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                env={"PATH": os.environ["PATH"], "HOME": data, "MINIO_ROOT_USER": user,
                                     "MINIO_ROOT_PASSWORD": password, "MINIO_BROWSER": "off"})
        try:
            serve(f"http://127.0.0.1:{port}", user, password)
        finally:
            proc.terminate()
            proc.wait(timeout=10)
