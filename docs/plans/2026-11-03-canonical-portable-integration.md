# Canonical checkpoint portable integration plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Remove sibling-worktree dependencies from the cancellation candidate and prove the exact pinned graph in a clean checkout.

**Architecture:** Preserve the tested runtime source and lower-stack revisions. Pin Kernel/executor to one Git source and pin the browser adapter to a portable delta-rs commit. Use self-contained bundles only to bootstrap unpublished objects during local verification; public fetchability is a separate gate.

**Tech Stack:** Rust 1.97.0, Cargo Git revisions, existing shipping-pin verifier, wasm-bindgen 0.2.118 and Playwright.

## 1. Freeze inputs and preserve the existing run

Start Axon from `b7a0fb175fdf5f79a4d812258319afbba46cca4a`, delta-rs from `e6eca689d5d3700c37053a307eb25145c70972ce`, and Kernel from `f08a97442b4a67c9d9252d776cacc6bce1e50227`. Use new integration branches. Preserve original checkouts and qualification inputs.

## 2. Make the adapter portable

Modify only `.cargo/config.toml` and `Cargo.lock` in the new delta-rs worktree. Replace the three external Kernel/executor path patches with canonical `https://github.com/daxis-io/delta-kernel-rs` and the full Kernel revision. Retain all lower-stack revisions and verify the lock changes introduce source identities without changing package versions.

Use a verified Kernel Git bundle and command-local URL rewrite while its commit is unpublished. Run the adapter cancellation/replay tests and commit the config/lock change locally.

## 3. Pin the Axon candidate

Modify root `Cargo.toml`, `crates/wasm-datafusion-poc/Cargo.toml`, `Cargo.lock` and `.github/shipping-fork-pins.toml`. Replace the three Kernel/executor paths and the adapter path with full Git revisions. Reconcile the policy with the already selected Arrow, object_store and DataFusion revisions; retain their source manifests unchanged. Reuse the existing verifier and its regression tests.

## 4. Prove a clean checkout

Create a new clone from the integration commit, without sibling source checkouts or Cargo path overrides. Resolve the graph through canonical Git URLs using command-local mirrors for the unpublished objects. Inspect full Cargo metadata: Git sources for Kernel/executor/adapter; every remaining path package inside the clean Axon checkout; no source duplicates for the selected Kernel/executor versions.

Run locked checkpoint native tests, a fresh WASM build, and the 54-case checkpoint browser matrix against regenerated bindings. Resolve the target through Cargo metadata, reuse installed toolchains, and retain exact inputs, outputs and failures. Run the existing pin-verifier regression suite; label surrogate pin checks separately from real-remote checks.

## 5. Record publication readiness

Commit a delivery note with source revisions, bundle and artifact hashes, clean-checkout receipts, and gate scope. Confirm no runtime source or lower-stack revision drift. Prepare exact new fork refs for publication; obtain separate authorization before remote writes. Do not relabel bundle-backed proof as public fetchability or optimized performance qualification.
