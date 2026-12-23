# WebKit editor timing

Opt-in, test-only timing for the two local-folder editor cases that time out in WebKit. It is a Playwright
reporter that is turned on with `AXON_EDITOR_TIMING=webkit`. It records times, not causes. See
[`webkit-editor-timing-reporter.ts`](../support/webkit-editor-timing-reporter.ts).

## Running it

**Controls.** These use synthetic pages and small made-up archives, and need no WASM:

```sh
node tests/webkit-editor-timing/check.mjs [webkit|chromium]
python3 -I tests/webkit-editor-timing/test_fetch_wasm.py
```

The "WebKit editor timing" workflow runs both on pull requests that change the reporter. Pull requests never
download an old artifact, and their job can only read the repository's contents.

**Real cases.** These run only by manual dispatch, against one build that you name:

```sh
gh workflow run webkit-editor-timing.yml --ref <branch> \
  -f wasm_artifact_url=https://github.com/daxis-io/axon/actions/runs/<run>/artifacts/<artifact> \
  -f archive_sha256=<digest of the whole artifact ZIP> \
  -f wasm_sha256=<digest of axon_web_wasm_bg.wasm>
```

- Take both digests from a record you trust, such as the log of the CI job that built and uploaded the
  artifact. A digest worked out from the download itself proves nothing.
- [`fetch_wasm.py`](fetch_wasm.py) checks the run, name and expiry, then the digest of the whole archive,
  then that it holds exactly the five expected plain files, then the WASM digest. Only then does it install
  the WASM, its loader and their type files. Its messages are fixed and never repeat what you typed.
- CI keeps `browser-qualification-wasm` for 7 days. If the artifact is missing, expired or not the one you
  named, the replay stops before it installs a browser. It never falls back to another build. Pull request
  checks are not affected.
- Use the artifact's own URL. A run that was re-run holds several artifacts with the same name.
- GitHub accepts a dispatch only once the workflow file is on the default branch, so the hosted replay has
  not run yet. Until then, replay locally. Put the same three inputs in a file as
  `{"inputs": {"wasm_artifact_url": "…", "archive_sha256": "…", "wasm_sha256": "…"}}`, run
  `GITHUB_EVENT_PATH=<file> python3 -I tests/webkit-editor-timing/fetch_wasm.py src/wasm` in
  `apps/axon-web`, then start Vite and run the workflow's Playwright command.

**Reading the evidence.** Each case lists its slow, failed and unfinished steps, such as `Set input files`,
and `after`, the time until the next case or the end of the run.

## Why it no longer looks into the page

The first versions also installed a script that took notes inside the page. That is where the page times below
come from. It is gone, because it could not be kept from affecting the case:

- Installing it is a browser command. If the reply comes after the setup limit, the script
  still runs on the next navigation. This was reproduced in WebKit with the real `addInitScript`. The handle
  that removes the script comes in the same late reply.
- A setup fixture with its own time limit keeps the wait out of the case's time, but not the late script out
  of the page. A separate command that turns the script on can be late in the same way.
- Running the case in a fresh context after a failed setup, or holding back its navigation, would change the
  case that is being measured.

The reporter sends the browser nothing. A repeat can still show that `setInputFiles` stayed open and how long
the run took to end. It cannot show again what the page did meanwhile.

## Findings from the earlier versions

Two hosted runs on Linux, Playwright 1.61.0, WASM
`7d12ddab7ee9cfa79ef5b761b15f78e31f74c21a0f60aee5a81fca88bf15665a` (run 51172232412, artifact
17597341529, archive `164a857d13d50f29802e24f2359965edaa2bb9f4dd3f333940d56a4cf4dcab35`, expires
2026-12-29). The evidence files are kept here because their artifacts expire too.

| Run / artifact                                                                                 | Observed                                                                                                                                                                                            |
| ---------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [51184259293 / 17600867786](evidence/stall-run-51184259293.json), malformed-folder case failed | `setInputFiles` ran from 9,678 to 60,062 ms. The page got the folder at 9,686 ms and its dialog contained the expected text at 9,720 ms. The page timer kept running, with a longest gap of 990 ms. |
| [51189076149 / 17601384196](evidence/teardown-run-51189076149.json), both cases passed         | The last case took 15.6 s. The run ended 30.1 s after that case did, so this delay is outside the test. Playwright's 30 s limit for closing a browser would fit, but was not observed.              |

Both files are unchanged from the runs. Their `-shown` and `-gone` marks say whether a dialog's DOM
text contained a phrase, not whether it was visible. The first file is from the probe's first version. It
labels the open call `pw:api` at line 2410, which is the `setFolderFiles` call, and leaves out the short `expect` that failed after the timeout.

**Correction.** Earlier analysis said that the first check of the `expect` never came back. In the traced
failure the `expect` had not started. `setInputFiles` hung after the page had already handled the files,
and Playwright then blamed the next line. This covers that one failure. Earlier failures were not traced and
may have another cause.

**Compared with #361.** That pull request traces the same case from inside the test and has a small
reproduction with no Axon or Kernel code. On local macOS WebKit it hung in 1 of 30 and 1 of 60 runs, with
the same shape: folder received at 721 ms, dialog text settled by 784 ms, `setInputFiles` back at 30,324 ms.
The earlier probe added a hosted Linux trace of the real case, a page timer that shows the page was responsive,
and the delay after the last case. It sent nothing to Playwright while a case ran.

**Possible cause, not confirmed.** For a folder, Playwright 1.61.0 starts an `evaluate` that listens for
`input`, sends the files without waiting for that listener to attach, then waits for the event. If the
event fires first, the call waits until the test ends. Both traces fit this race, but neither recorded
when the listener attached.
