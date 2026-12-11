# Kernel #13 browser qualification

This read-only workflow qualifies the registered Roeap facade on GitHub-hosted Ubuntu 24.04 x86_64 with the headless Chromium, Firefox and WebKit builds distributed by Playwright 1.57.0. It uses the existing #171 anonymous read of the pinned public S3 fixture.

The [retained candidate record](EVIDENCE.md) reports the source pins, output hashes, gate verdicts and receipt provenance from the revised hosted run.

The PR branch runs the workflow on pushes that change its code. Once the workflow is on Axon main, rerun it via Actions or with:

```sh
gh workflow run kernel-checksum-browser-qualification.yml --repo daxis-io/axon --ref main
```

The job checks out and records the event's exact Axon SHA. Build and harness inputs remain fixed to the commits in [run.sh](run.sh). Use the run's **Re-run jobs** action to repeat the same event SHA. The dispatch accepts no revision overrides.

The candidate pin in [run.sh](run.sh) is the reviewed [Kernel #13 head](https://github.com/daxis-io/delta-kernel-rs/commit/830cf001f807d5a9fc6a687061efc0319e7ab899). The hosted job checks out that commit and the fixed Core commit, seeds the standalone consumer with the archived resolved lock, runs locked Cargo with Rust 1.91.1, and checks the linked manifests of Kernel and Core and their derives. The release uses `opt-level=z`, the archived WASM config and wasm-bindgen 0.2.126. It runs on a standard Ubuntu 24.04 runner with at least 12 GiB free at the start of compilation. It does not clean the runner or borrow a local target. An empty pin is the reference-only mode used in the first [hosted replay](https://github.com/daxis-io/axon/actions/runs/48816144622). That mode runs the exact archived package and does not compile Rust.

The workflow checks DAT v0.0.8-preview archive SHA-256 before extraction and compares the per-fixture inventory to the archived campaign. The candidate must preserve every archived DAT case except the two listed-CRC selections. Both must change from returning a row to the expected missing-action open refusal with no data object request or Arrow callback. The store-only and omitted CRC controls, restored genesis control, Trino V2 result and the classic checkpoint-only read remain unchanged. Per engine, Spark parity moves from 22/25 to 24/25. The lone intentional discrepancy means the raw DAT command still exits 1. That exit alone cannot pass this workflow.

The independent comparison also requires 162 registered corpus cases and 69 lifecycle/storage observations across Chromium, Firefox and WebKit. It compares decoded results, on-wire Arrow hashes and data ranges, and reports log GET counts, bytes, and per-request differences independently. Missing tests or an unreachable public fixture are failures, not reduced coverage treated as a pass.

The Actions artifact contains the run/source identities, executed commands and versions, candidate Cargo link and lock receipts, JS, decoded and Brotli WASM with SHA-256 checksums and sizes, browser-loaded module hashes, DAT and corpus Arrow receipts, lifecycle/storage observations, comparison and log deltas. It also records the locked native Kernel `log_segment::crc_tests` output. Setup failures preserve the available evidence. The size budget is 6,291,456 Brotli bytes. The pre-#13 archive decodes to the pinned module and has a 5,198,389-byte Brotli body.

## Retained Git pins

Axon main already contains the facade and archived receipts at `80e37070`, the worker at `f3c45829`, and the wire harness at the [#172 merge commit](https://github.com/daxis-io/axon/commit/2090d9980a70e237eb7ba2280d50dc891e2fa42d). The landed wire harness adds the worker digest to live corpus receipts. Archived reference receipts predate that field.

The exact fixture commit `8d52f15d` still depends on [Axon #148](https://github.com/daxis-io/axon/pull/148). The Core pin `fb524abf` depends on [delta-rs #3](https://github.com/daxis-io/delta-rs/pull/3), based on `qualification/roeap-a686c3b`. The Kernel pin `830cf001` depends on the stack [#5](https://github.com/daxis-io/delta-kernel-rs/pull/5), [#6](https://github.com/daxis-io/delta-kernel-rs/pull/6), [#7](https://github.com/daxis-io/delta-kernel-rs/pull/7), and [#13](https://github.com/daxis-io/delta-kernel-rs/pull/13), based on `qualification/roeap-2cf0154`. Long-term replay after those source branches are deleted requires that the pinned commits become reachable from retained branches or tags. Merge commits can preserve that ancestry. Squash or rebase merges require retention of the original commits or fresh qualification of revised pins. The run uses exact Git objects and fails when one is unavailable.

The frozen consumer lock also names external Roeap commits. The observed refs containing the pins are `roeap/delta-rs:olai/sm-plans` (`a686c3be`), `roeap/delta-kernel-rs:sm-plans-consolidation` (`2cf01549`), and `roeap/arrow-rs:wasm-codec-58.3.0` (`e76f4cfd`). Long-term source replay requires those Git objects, the pinned DAT asset, and the locked registry and toolchain downloads.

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
