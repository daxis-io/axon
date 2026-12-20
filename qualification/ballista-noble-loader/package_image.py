#!/usr/bin/env python3
"""Assemble or inspect the sealed, package-only amd64 image. Never imports or runs it."""
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tarfile

BASE = "b7521181b30c566b297c6b60a0a59124213353c05552c67c76285ffef2866486"
BASE_DIFF = "sha256:2dbe8c98febd7694a110964da523db76d0540c7a6477b38c2f25122d81b5b24a"
DERIVED = "sha256:2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1"
ARCHIVE = "29002bda7059e039f7320d103dc542302fc5ebd55f521f2788cdfc1f2f266ee8"
ELF = "881844a108b0148ce42f47b590462a7cd0676d73ea6deec5ff11a925945947fc"
ELF_SIZE = 586650608
PATH_IN_IMAGE = "opt/axon/bin/axon-ballista-spike"
DIRS = ("opt/axon", "opt/axon/bin")
PROVENANCE = {"org.opencontainers.image.base.digest": "sha256:" + BASE,
              "org.opencontainers.image.base.name": "docker.io/library/ubuntu"}
OCI = "application/vnd.oci.image."
MD = OCI + "manifest.v1+json"
CD = OCI + "config.v1+json"
LD = OCI + "layer.v1.tar+gzip"
IDX = OCI + "index.v1+json"
PLATFORM = {"os": "linux", "architecture": "amd64"}
RUNTIME = {"User": "65532:65532", "Entrypoint": ["/" + PATH_IN_IMAGE],
           "Cmd": ["self-check"], "WorkingDir": "/"}


def require(condition, code):
    if not condition:
        raise ValueError(code)


def sha(stream):
    return hashlib.file_digest(stream, "sha256").hexdigest()


def file_sha(path):
    with path.open("rb") as stream:
        return sha(stream)


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def descriptor(path, media):
    return {"mediaType": media, "size": path.stat().st_size, "digest": "sha256:" + file_sha(path)}


def blob_path(layout, desc):
    digest = desc["digest"]
    require(digest.startswith("sha256:") and len(digest) == 71 and
            all(c in "0123456789abcdef" for c in digest[7:]), "BLOB_DIGEST")
    return layout / "blobs" / "sha256" / digest[7:]


def checked_blob(layout, desc, media):
    path = blob_path(layout, desc)
    require(descriptor(path, media) == desc, "BLOB_BYTES")
    return path


def config(diff):
    return {**PLATFORM, "rootfs": {"type": "layers", "diff_ids": [BASE_DIFF, diff]}, "config": RUNTIME}


def layer_member(name, mode, kind, size=0):
    entry = tarfile.TarInfo(name)
    entry.mode = mode
    entry.type = kind
    entry.size = size
    return entry


def verify(layout, base_layer):
    require(json.loads((layout / "oci-layout").read_bytes()) == {"imageLayoutVersion": "1.0.0"}, "LAYOUT")
    index = json.loads((layout / "index.json").read_bytes())
    require(index["schemaVersion"] == 2 and index["mediaType"] == IDX and len(index["manifests"]) == 1, "INDEX")
    item = dict(index["manifests"][0])
    require(item.pop("platform") == PLATFORM, "PLATFORM")
    require(item["digest"] == DERIVED, "DERIVED_MANIFEST")
    manifest = json.loads(checked_blob(layout, item, MD).read_bytes())
    require(manifest["schemaVersion"] == 2 and manifest["mediaType"] == MD and
            manifest["annotations"] == PROVENANCE and len(manifest["layers"]) == 2 and
            manifest["layers"][0] == base_layer, "BASE_OR_MANIFEST")
    base, app = [checked_blob(layout, d, LD) for d in manifest["layers"]]
    with gzip.open(base) as stream:
        require("sha256:" + sha(stream) == BASE_DIFF, "BASE_DIFF")
    with gzip.open(app) as stream:
        app_diff = "sha256:" + sha(stream)
    image = json.loads(checked_blob(layout, manifest["config"], CD).read_bytes())
    require(image == config(app_diff), "IMAGE_CONFIG")
    with tarfile.open(app, "r|gz") as layer:
        for name in DIRS:
            entry = layer.next()
            require(entry and entry.name.rstrip("/") == name and entry.isdir() and
                    (entry.uid, entry.gid, entry.mode, entry.mtime) == (0, 0, 0o755, 0), "DIRECTORY")
        entry = layer.next()
        require(entry and entry.name == PATH_IN_IMAGE and entry.isfile() and
                (entry.uid, entry.gid, entry.mode, entry.mtime, entry.size) ==
                (0, 0, 0o555, 0, ELF_SIZE), "ELF_MEMBER")
        with layer.extractfile(entry) as stream:
            require(sha(stream) == ELF, "ELF_DIGEST")
        require(layer.next() is None, "EXTRA_LAYER_MEMBER")
    require({p.name for p in (layout / "blobs" / "sha256").iterdir()} ==
            {d["digest"][7:] for d in (item, manifest["config"], *manifest["layers"])}, "LAYOUT_MEMBERS")
    return {"status": "verified-static", "manifest": item, "config": manifest["config"],
            "layers": manifest["layers"], "diff_ids": [BASE_DIFF, app_diff],
            "elf_sha256": ELF, "elf_size": ELF_SIZE, "runtime": RUNTIME,
            "executed": False, "pushed": False}


def assemble(layout, source, archive, base_layer):
    require(shutil.disk_usage(layout.parent).free >= 4 * 1024**3, "SCRATCH_FLOOR")
    require(file_sha(archive) == ARCHIVE, "ARCHIVE_DIGEST")
    layout.mkdir()
    (layout / "blobs" / "sha256").mkdir(parents=True)
    base_source = source / "layer-0.tar.gz"
    require(descriptor(base_source, LD) == base_layer, "BASE_LAYER")
    with tarfile.open(base_source, "r:gz") as layer:
        base_opt = [m for m in layer if m.name.rstrip("/") == "opt" or m.name.startswith("opt/axon")]
        require(len(base_opt) == 1 and base_opt[0].name.rstrip("/") == "opt" and base_opt[0].isdir(), "BASE_OVERLAP")
    shutil.copyfile(base_source, blob_path(layout, base_layer))
    layer_file = layout / "app.tar.gz"
    with tarfile.open(archive, "r|xz") as sealed, layer_file.open("xb") as raw:
        entry = sealed.next()
        require(entry and entry.name == "axon-ballista-spike" and entry.isfile() and
                entry.size == ELF_SIZE, "SOURCE_MEMBER")
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=3, mtime=0) as gz:
            with tarfile.open(fileobj=gz, mode="w|", format=tarfile.USTAR_FORMAT) as layer:
                for name in DIRS:
                    layer.addfile(layer_member(name, 0o755, tarfile.DIRTYPE))
                with sealed.extractfile(entry) as stream:
                    layer.addfile(layer_member(PATH_IN_IMAGE, 0o555, tarfile.REGTYPE, ELF_SIZE), stream)
        entry = sealed.next()
        require(entry and entry.name == "build-identity.json" and entry.isfile() and entry.size <= 1024,
                "SOURCE_IDENTITY_MEMBER")
        identity = json.load(sealed.extractfile(entry))
        require(identity["executable_sha256"] == ELF and identity["axon_reviewed_head"] ==
                "b34ae81a090e24e95ed9495ab94a6c763273190f" and sealed.next() is None, "SOURCE_IDENTITY")
    app = descriptor(layer_file, LD)
    layer_file.rename(blob_path(layout, app))
    with gzip.open(blob_path(layout, app)) as stream:
        diff = "sha256:" + sha(stream)

    def write_blob(value, media):
        data = encode(value)
        desc = {"digest": "sha256:" + hashlib.sha256(data).hexdigest(), "mediaType": media, "size": len(data)}
        blob_path(layout, desc).write_bytes(data)
        return desc

    manifest = write_blob({"schemaVersion": 2, "mediaType": MD, "layers": [base_layer, app],
                           "config": write_blob(config(diff), CD), "annotations": PROVENANCE}, MD)
    (layout / "index.json").write_bytes(encode({"schemaVersion": 2, "mediaType": IDX,
                                                "manifests": [{**manifest, "platform": PLATFORM}]}))
    (layout / "oci-layout").write_bytes(encode({"imageLayoutVersion": "1.0.0"}))


def place_elf(layout, root, receipt):
    """Only into an empty, private root freshly created from the verified base."""
    opt = root / "opt"
    require(opt.is_dir() and not opt.is_symlink(), "DESTINATION_OPT")
    for name in DIRS:
        (root / name).mkdir(mode=0o755)
        (root / name).chmod(0o755)
    with tarfile.open(blob_path(layout, receipt["layers"][1]), "r|gz") as app:
        app.next()
        app.next()
        entry = app.next()
        require(entry.name == PATH_IN_IMAGE and entry.isfile() and entry.size == ELF_SIZE, "DERIVED_ELF")
        path = root / PATH_IN_IMAGE
        with app.extractfile(entry) as src, path.open("xb") as dest:
            shutil.copyfileobj(src, dest, length=1024 * 1024)
        require(file_sha(path) == ELF, "DERIVED_ELF_DIGEST")
        path.chmod(0o555)


if __name__ == "__main__":
    action, base_dir, elf_archive, output = sys.argv[1:]
    src, archive, layout = map(Path, (base_dir, elf_archive, output))
    manifest_path = src / "manifest.json"
    require(file_sha(manifest_path) == BASE, "BASE_MANIFEST")
    original = json.loads(manifest_path.read_bytes())
    require(original["mediaType"] == MD and len(original["layers"]) == 1 and
            descriptor(src / "config.json", CD) == original["config"], "BASE_CONFIG")
    original_config = json.loads((src / "config.json").read_bytes())
    require(all(original_config.get(k) == v for k, v in PLATFORM.items()) and
            original_config["rootfs"] == {"type": "layers", "diff_ids": [BASE_DIFF]}, "BASE_IDENTITY")
    layer = original["layers"][0]
    require(action in ("assemble", "verify"), "ACTION")
    if action == "assemble":
        assemble(layout, src, archive, layer)
    print(json.dumps(verify(layout, layer), indent=2, sort_keys=True))
