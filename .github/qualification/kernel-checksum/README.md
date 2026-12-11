# Kernel #13 browser qualification

This is a read-only proof of the registered Roeap facade, not an editor release. The only trigger is a push touching the proof to the same-repository Axon PR branch. No cloud secret, deployment, private grant, UC or Databricks call is used. The existing #171 storage suite includes an anonymous read of its pinned public S3 fixture.

The candidate pin in [run.sh](run.sh) is the reviewed [Kernel #13 head](https://github.com/daxis-io/delta-kernel-rs/commit/830cf001f807d5a9fc6a687061efc0319e7ab899). The hosted job checks out that commit and the fixed Core commit, seeds the standalone consumer with the archived resolved lock, runs locked Cargo with Rust 1.91.1, and checks the linked manifests of Kernel and Core and their derives. The release uses `opt-level=z`, the archived WASM config and wasm-bindgen 0.2.126. It runs on a standard Ubuntu 24.04 runner with at least 12 GiB free at the start of compilation. It does not clean the runner or borrow a local target. An empty pin is the reference-only mode used in the first [hosted replay](https://github.com/daxis-io/axon/actions/runs/48816144622). That mode runs the exact archived package and does not compile Rust.

The candidate must preserve every archived DAT case except the two listed-CRC selections. Both must change from returning a row to the expected missing-action open refusal with no data object request or Arrow callback. The store-only and omitted CRC controls, restored genesis control, Trino V2 result and the classic checkpoint-only read remain unchanged. Per engine, Spark parity moves from 22/25 to 24/25. The lone intentional discrepancy means the raw DAT command still exits 1. That exit alone cannot pass this workflow.

The independent comparison also requires 162 registered corpus cases and 69 lifecycle/storage observations across Chromium, Firefox and WebKit. It compares decoded results, on-wire Arrow hashes and data ranges, and reports log GET counts, bytes, and per-request differences independently. Missing tests or an unreachable public fixture are failures, not reduced coverage treated as a pass.

The Actions artifact contains the run/source identities, executed commands and versions, candidate Cargo link and lock receipts, JS, decoded and Brotli WASM with SHA-256 checksums and sizes, browser-loaded module hashes, DAT and corpus Arrow receipts, lifecycle/storage observations, comparison, and log deltas. Setup failures preserve the available evidence. The size budget is 6,291,456 Brotli bytes. The pre-#13 archive decodes to the pinned module and has a 5,198,389-byte Brotli body.

## Offline validator replay

From the Axon branch root, with the four archived Axon revisions already in Git, Python 3.11+ and Brotli installed:

```sh
mkdir -p poc/roeap-browser/conformance/.run
work=$(mktemp -d "$PWD/poc/roeap-browser/conformance/.run/checksum-offline.XXXXXX")
bash .github/qualification/kernel-checksum/run.sh archive "$work"
python3 -B .github/qualification/kernel-checksum/test_verify.py "$work" -v
actionlint .github/workflows/kernel-checksum-browser-qualification.yml
shellcheck .github/qualification/kernel-checksum/run.sh
```

Archive replay rehashes the exact package and compares the retained receipts. It does not start a browser, read S3, or build WASM. The synthetic validator controls are not candidate evidence.
