# Browser Engine SDK Implementation Plan

**Goal**

Prove a separately built web project can install a versioned Axon browser SDK tarball and run a pinned Delta query using the packaged worker and WASM.

**Architecture**

Axon owns query admission, execution, paging and Arrow IPC. The host owns the pinned snapshot descriptor and data authorization. The distribution contains an ESM client and declarations, the worker asset tree and a manifest with source and byte identity. The consumer receives the package, not the Axon source or app bundle. This is a preview build and a PR, with no registry publication or deployment.

**Baseline**

DF53.1 at Axon `4509f122b046226cce0fff0c8cd33184e2738181` includes the #146 safety fixes. CI run `47607340782` qualified that source and produced prebuilt `15970257874` and release evidence `15970652435`. Verified copies are in `.polly/engine-sdk-bootstrap-4509f12/` at the primary worktree. Use attested WASM outputs for the local test rather than compiling Rust on the disk-constrained host. Document the repeatable producer path without hard-coding this run into the package.

## 1. Define the installed asset boundary

Start with the consumer acceptance check. It should fail when the tarball is absent and when a required packaged asset is missing. Reuse the shipping `createAxonBrowserClient`, coordinator and child worker without duplicating engine logic. Package JS, declarations, glue and WASM with a relative asset map and hashes. Keep the host's worker URL controls and the website's existing use unchanged. Test a non-root deployment path with same-origin worker assets.

## 2. Produce and install the package

Use `npm pack` and inspect the payload. Install that exact tarball in a fresh project outside the Axon checkout with lifecycle scripts disabled. Typecheck the SDK import. Build and serve the host independently with no workspace links, Axon source imports, Rust, Vercel or provider credentials. Keep registry and production distribution decisions out of scope.

## 3. Prove the engine boundary

Use the existing public S3 performance fixture through a host-authored descriptor pinned to v10. Run the same scalar aggregate as #158. The result must be `1048576,20000000000,20001048575,549755289600`, with digest `2ba8cf341ff449c72530427c88fda79aa17e47fd51a958b296d549ef52e7fdc5`. Require browser WASM execution, positive Parquet range work and at least one genuine partial 206. Reject a conflicting unsupported capability and a wrong snapshot, and check that typed query refusal leaves the session usable. Verify packaged asset identities and disposal. Prove Chromium first and report exactly which other browsers, if any, ran.

## 4. Retain evidence and open the PR

Record producer source, tarball and WASM digests, browser result and verification commands. Run targeted type, lint, format and browser gates. Open a scoped PR with independent review to follow. Raw URI discovery, default governed-data spill, DF55, Turntable adoption, website deployment and registry publication are separate work.
