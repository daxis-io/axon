# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0", "pyarrow==22.0.0"]
# ///
"""Bind the existing browser gates to independently supplied build identities."""

import argparse
import hashlib
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKER = "5431fb6343c623921aa06d503d5ff5c81705f43d269cb13e82eb293b505322bd"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gate", choices=["dat", "corpus", "recovery"])
    parser.add_argument("--wasm", required=True)
    parser.add_argument("--glue", required=True)
    parser.add_argument("--pkg", required=True, type=Path)
    parser.add_argument("--worker-root", type=Path, help="source tree extracted from #171")
    args, rest = parser.parse_known_args()
    for filename, expected in [("proof_bg.wasm", args.wasm), ("proof.js", args.glue)]:
        if hashlib.sha256((args.pkg / filename).read_bytes()).hexdigest() != expected:
            parser.error(f"unexpected {filename} digest")
    sys.argv[1:] = ["--pkg", str(args.pkg), *rest]
    if args.gate == "dat":
        sys.path.insert(0, str(HERE.parent / "conformance"))
        import campaign

        return campaign.main(args.wasm, args.glue, reduced_genesis=True)
    if args.worker_root is None:
        parser.error("supply --worker-root for #171 gates")
    source = args.worker_root.resolve() / "poc/roeap-browser"
    if hashlib.sha256((source / "worker.js").read_bytes()).hexdigest() != WORKER:
        parser.error("unexpected #171 worker")
    sys.path[:0] = [str(source), str(source / "qualification")]
    if args.gate == "corpus":
        import wire

        return wire.main()
    import runtime

    runtime.WASM = args.wasm
    return runtime.main()


if __name__ == "__main__":
    sys.exit(main())
