# Checkpoint cancellation fixture

This metadata-only version-zero checkpoint contains 32 distinct add actions,
copied from the classic checkpoint fixture. Data files are intentionally absent:
the browser test cancels preparation and queries the previously registered table.
The manifest records the exact checkpoint bytes and hashes.

Regenerate from the repository root:

```sh
cargo +1.97.0 shared run --offline --locked -p wasm-datafusion-poc --example generate_checkpoint_cancel_fixture -- apps/axon-web/tests/fixtures/canonical-checkpoint-cpu-cancel
```

The browser test waits for a cancellation check inside task execution, then sends
a normal SDK cancellation message. It verifies one terminal error, preservation
of the old table, and a successful subsequent open. This is a functional
regression test; it does not establish a maximum synchronous turn duration.
