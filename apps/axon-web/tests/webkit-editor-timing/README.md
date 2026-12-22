# WebKit editor timing

An opt-in, test-only probe for the two local-folder editor cases that time out in WebKit.
`AXON_EDITOR_TIMING=webkit` turns it on. It records times, not causes. See
[`webkit-editor-timing.ts`](../support/webkit-editor-timing.ts) for how it works.

## Running it

**Controls.** `node tests/webkit-editor-timing/check.mjs [webkit|chromium]` uses synthetic pages and
needs no WASM. The "WebKit editor timing" workflow runs it on pull requests that change the probe.
Pull requests never download an old artifact.

**Real cases.** These run only by manual dispatch, against one build that you name:

```sh
gh workflow run webkit-editor-timing.yml --ref <branch> \
  -f wasm_artifact_url=https://github.com/daxis-io/axon/actions/runs/<run>/artifacts/<artifact> \
  -f wasm_sha256=<digest of axon_web_wasm_bg.wasm>
```

- GitHub accepts a dispatch only once the workflow file is on the default branch. Until then, run
  `fetch-wasm.sh <url> <digest> src/wasm` in `apps/axon-web`, start Vite and run the workflow's
  Playwright command locally.
- CI keeps `browser-qualification-wasm` for 7 days. If the artifact is missing, expired, from another
  run or has another digest, the replay stops before it installs a browser and says which. It never
  falls back to another build. Pull request checks are not affected.
- Use the artifact's own URL. A run that was re-run holds several artifacts with the same name.

## Findings so far

Two hosted runs on Linux, Playwright 1.61.0, WASM
`7d12ddab7ee9cfa79ef5b761b15f78e31f74c21a0f60aee5a81fca88bf15665a` (run 51172232412, artifact
17597341529, expires 2026-12-29). The evidence files are kept here because their artifacts expire too.

| Run / artifact                                                                                 | Observed                                                                                                                                                                               |
| ---------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [51184259293 / 17600867786](evidence/stall-run-51184259293.json), malformed-folder case failed | `setInputFiles` ran from 9,678 to 60,062 ms. The page got the folder at 9,686 ms and showed the expected text at 9,720 ms. The page timer kept running, with a longest gap of 990 ms.  |
| [51189076149 / 17601384196](evidence/teardown-run-51189076149.json), both cases passed         | The last case took 15.6 s. The run ended 30.1 s after that case did, so this delay is outside the test. Playwright's 30 s limit for closing a browser would fit, but was not observed. |

The first file is from the probe's first version. It labels the open call `pw:api` at line 2410, which
is the `setFolderFiles` call, and leaves out the short `expect` that failed after the timeout.

**Correction.** Earlier analysis said that the first check of the `expect` never came back. In the traced
failure the `expect` had not started. `setInputFiles` hung after the page had already handled the files,
and Playwright then blamed the next line. Earlier failures were not traced, so this is only likely there.

**Compared with #361.** That pull request traces the same case from inside the test and has a small
reproduction with no Axon or Kernel code. On local macOS WebKit it hung in 1 of 30 and 1 of 60 runs, with
the same shape: folder received at 721 ms, dialog settled by 784 ms, `setInputFiles` back at 30,324 ms.
This probe adds a hosted Linux trace of the real case, a page timer that shows the page was responsive,
and the delay after the last case. It sends nothing to Playwright while a case runs.

**Possible cause, not confirmed.** For a folder, Playwright 1.61.0 starts an `evaluate` that listens for
`input`, sends the files without waiting for that listener to attach, then waits for the event. If the
event fires first, the call waits until the test ends. Both traces fit this race, but neither recorded
when the listener attached.
