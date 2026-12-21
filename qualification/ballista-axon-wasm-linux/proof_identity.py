"""Bind the linked executable and joined receipt to the externally reviewed head."""
import hashlib
import json
from pathlib import Path
import re
import sys


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file,"sha256").hexdigest()


def binding(binary, head, label):
    if not re.fullmatch(r"[a-f0-9]{40}",head) or label!="baw-"+head:
        raise ValueError("unmatched SHA-bound review label")
    return {"axon_reviewed_head":head,"review_trigger_label":label,"executable_sha256":sha(binary)}


def verify(path, binary, head, label):
    expected=binding(binary,head,label)
    if json.loads(path.read_text())!=expected:
        raise ValueError("linked proof identity mismatch")
    return expected


def verify_receipt(path, binary, head, label):
    expected=binding(binary,head,label)
    receipt=json.loads(path.read_text())
    if receipt.get("build_identity")!=expected or receipt.get("adapter_sha256")!=expected["executable_sha256"]:
        raise ValueError("joined receipt identity mismatch")


if __name__=="__main__":
    mode, file, executable, head, label = sys.argv[1:]
    path, binary=Path(file), Path(executable)
    if mode=="create":
        with path.open("x") as f:
            json.dump(binding(binary,head,label),f,indent=2)
            f.write("\n")
    elif mode=="receipt":
        verify_receipt(path,binary,head,label)
    else:
        raise SystemExit("unknown proof identity mode")
