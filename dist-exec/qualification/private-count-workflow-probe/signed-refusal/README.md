# Offline signed COUNT admission refusal

`SignedCountRefusal` ignores Workflow instance params. Its only step sends a
fixed `POST http://axon-count-dispatch.invalid/v3/count` through the named
`CountDispatch` Service binding with manual redirects, a three-second step
timeout, and zero step retries. The step requires JSON and the exact 403
`{"error":"count_admission_missing"}` bytes before returning the typed
`{ status: 403, error: "count_admission_missing" }` result.

`fixture.mjs` pins the synthetic owner, execution, profile, one-byte allowance
and `signed-refusal/` prefix. The caller serializes the V3 body with a deadline
20 seconds from signing. It uses Web Crypto HMAC-SHA256 over the dispatch
prefix followed by those exact UTF-8 body bytes. The local runner generates a
fresh random 32-byte key per rehearsal and supplies its lowercase hex through
in-memory bindings `FIXTURE_COUNT_HMAC_KEY` on the caller and
`COUNT_DISPATCH_HMAC_KEY` on the dispatcher. Keep those bindings secret in
any separately approved hosted use. Use only the disposable fixture key.
The recipe needs no key input. The caller logs no request data, and the
observations and receipt contain neither the key nor signing headers.

The dispatcher uses `OUTPUT_URI_PREFIX=r2://axon-count-signed-refusal/signed-refusal/`.
There is no bucket binding. The existing empty CONTROL stand-in returns null
only for `signed-refusal/_ops/count-admission-v1/<owner>/<execution>`. The
rehearsal wraps the real dispatcher with the existing local observer and binds
the existing denied COUNT_LEAF and TABLES stand-ins. It runs an unsigned POST
of the same fixture shape first, followed by one signed Workflow instance.
The verifier requires one dispatch trace batch for each request, an empty
unsigned trace and 401 `unauthorized`, one forwarded CONTROL get and one
matching callee event for the signed case, and zero outbound attempts. Exact
trace and event equality also checks for zero scan and table operations and
zero repeated dispatches. The verifier replays both traces against missing,
extra, and wrong-key events and a duplicate dispatch batch.

## Run locally

Run from the Axon repository root. The product `count-dispatch.js` and
`lib.js`, and the reused `observe.mjs` and `stand-ins.mjs` are loaded directly from
Git commit `5e64791bf547285b0d9c328341355ecad7fcef3d`. Keep that commit
available locally. The runner records SHA-256 hashes for the modules and config. The retained tools are
macOS ARM64 Node 22.17.0, Wrangler 4.169.1, Miniflare 5.20261127.1-beta, and
workerd 1.20261127.1. The runner checks the tool manifest, lockfile and workerd
binary hashes from [the retained tool pins](../../ballista-managed-count/inputs-macos-arm64.json).

Set `node22` and `tools_package` to the absolute retained Node and tool
installation's `package.json` paths. The sandbox allows loopback only for
workerd. Use a new scratch directory for each run.

```sh
probe=dist-exec/qualification/private-count-workflow-probe
signed="$probe/signed-refusal"
sandbox=dist-exec/qualification/ballista-managed-count/localhost.sb
scratch=$(mktemp -d /private/tmp/axon-signed-count-refusal.XXXXXXXX)
mkdir "$scratch/home" "$scratch/tmp"

env -i PATH=/usr/bin:/bin HOME="$scratch/home" TMPDIR="$scratch/tmp" \
  /usr/bin/sandbox-exec -f "$sandbox" \
  "$node22" "$signed/qualify.mjs" "$tools_package" "$scratch/observed.json"
env -i PATH=/usr/bin:/bin /usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  "$node22" "$signed/verify.mjs" "$scratch/observed.json" "$scratch/receipt.json"
env -i PATH=/usr/bin:/bin HOME="$scratch/home" TMPDIR="$scratch/tmp" AXON_WRANGLER_PACKAGE="$tools_package" \
  /usr/bin/sandbox-exec -f "$sandbox" "$node22" --test "$probe/probe.test.mjs"
```

The receipt covers local named-dispatch binding member accesses and callee
events. The pre-existing observer intercepts property reads and method
lookup. Other reflective operations fall outside that observer. Hosted
acceptance still requires the separately reviewed management and Logpush
readbacks, the signing-header retention preflight, and persisted evidence
linked to the exact hosted instance and deployment pins. The unsigned GET
operator expects 404 and zero stand-in operations. Its hosted verdict does
not apply to this POST.
