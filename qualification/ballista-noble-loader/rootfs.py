"""Single-layer, no-follow materialization. Every output lives under a private root."""
import os
from pathlib import Path, PurePosixPath
import tarfile

import pins
from prepare import require, stream


def parts(name):
    require(0 < len(name) <= 512 and not name.startswith("/") and "\x00" not in name, "MEMBER_PATH")
    clean = name.removeprefix("./").rstrip("/")
    require(clean not in (".", "") and all(p not in ("", ".", "..") for p in clean.split("/")), "MEMBER_PATH")
    return clean


def symlink_target(name, target):
    require(target and len(target) <= 512 and "\x00" not in target, "SYMLINK_TARGET")
    stack = [] if target.startswith("/") else name.split("/")[:-1]
    for p in target.split("/"):
        if p in ("", "."):
            continue
        if p == "..":
            require(stack, "SYMLINK_ESCAPE")
            stack.pop()
        else:
            stack.append(p)


def inventory(t, pinned=True):
    tree = {}
    count = 0
    size = 0
    for m in t:
        count += 1
        require(count <= 4000, "MEMBER_LIMIT")
        name = parts(m.name)
        require(name not in tree and not any(p.startswith(".wh.") for p in name.split("/")), "MEMBER_DUP_OR_WHITEOUT")
        require(m.type in (tarfile.REGTYPE, tarfile.AREGTYPE, tarfile.DIRTYPE, tarfile.SYMTYPE, tarfile.LNKTYPE)
                and not m.pax_headers and not m.sparse, "MEMBER_TYPE_OR_METADATA")
        require(0 <= m.uid <= 65535 and 0 <= m.gid <= 65535 and (m.isfile() or m.size == 0), "MEMBER_ATTRS")
        if m.isfile():
            size += m.size
            require(0 <= m.size and size <= pins.DIFF[0], "MEMBER_BYTES")
        elif m.issym():
            symlink_target(name, m.linkname)
        elif m.islnk():
            target = parts(m.linkname)
            require(target in tree and tree[target].isfile(), "HARDLINK_TARGET")
            target_m = tree[target]
            require((m.uid, m.gid, m.mode) == (target_m.uid, target_m.gid, target_m.mode), "HARDLINK_ATTRS")
        tree[name] = m
    for name in tree:
        for parent in PurePosixPath(name).parents:
            if str(parent) != ".":
                require(str(parent) in tree and tree[str(parent)].isdir(), "MEMBER_ANCESTOR")
    if pinned:
        require(count == 3442 and size == 78202872, "NOBLE_MEMBER_CENSUS")
    return tree


def materialize(archive, root):
    with tarfile.open(archive, "r:gz") as t:
        members = inventory(t)
        root.mkdir(mode=0o700)
        # All parents are verified directories; no symlinks or hard links exist during writes.
        directories = sorted((n for n, x in members.items() if x.isdir()), key=lambda n: n.count("/"))
        for name in directories:
            (root / name).mkdir(mode=0o700)
        for name, m in members.items():
            if m.isfile():
                dest = root / name
                with t.extractfile(m) as src:
                    stream(src, dest, m.size, m.size)
                os.chown(dest, m.uid, m.gid, follow_symlinks=False)
                os.chmod(dest, m.mode)
        for name, m in members.items():
            if m.islnk():
                os.link(root / parts(m.linkname), root / name, follow_symlinks=False)
            elif m.issym():
                os.symlink(m.linkname, root / name)
                os.chown(root / name, m.uid, m.gid, follow_symlinks=False)
        for name in reversed(directories):
            m = members[name]
            os.chown(root / name, m.uid, m.gid, follow_symlinks=False)
            os.chmod(root / name, m.mode)
        root.chmod(0o755)
