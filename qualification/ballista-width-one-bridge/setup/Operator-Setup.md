# Offline width-one operator setup

**Fixture ready. Execution held until the Worker owner hands over a reviewed runnable bridge.** The Worker owner started implementation from Axon `0aeb01c44a4dedead607adedced88d1f4433730a` in an isolated checkout and is checking overlap with #264 without editing it. This is a candidate source base, not an artifact pin.

## Prepared inputs

- `bindings.json` contains the two byte-verified templates as consumed by the unchanged Ballista ELF. `fixture/` is the sealed Delta v0 log, Parquet and deletion vector, staged only as local files. `Expected.json` carries the typed result, per-partition rows and IPC digests, and expected emulated reads. The logical root must remain identical in the requests. No real bucket is used.
- Reuse the exact #280 ELF (`881844a108b0148ce42f47b590462a7cd0676d73ea6deec5ff11a925945947fc`, retained artifact `17337754911`), the #294-verified local Noble package (`sha256:2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1`), and the real Axon V1 leaf (`1f49645f0b7f7d6f264b44a698271128a05b5ac1`, archive `16602725559`). These are distinct pins. No new builds or copies of the ELF or OCI are required by this staging step.
- Prior fixture, receipt checker, acceptance and provider separation remain documented in [the sealed bridge preflight](../ballista-width-one-bridge-preflight-20261220/Operator-Preflight.md). The unchanged stock #280 wrapper passes the fixture credential through. It is an observation reference only, not the bridge.

## Activation checklist

1. Check `shasum -a 256 -c SHA256SUMS`. Verify the reviewed bridge source/tree and runnable bytes, launch/stop command, named leaf and StopStatus bindings, fixture storage/root and non-secret observer interface. The assignment authority must bind the actual current scheduler task and attempt and determine its deadline independently of the V1 caller-supplied budget or public fixture header. If the bridge depends on an ELF change or on provider resources, stop and report the mismatch.
2. Use an authorized disposable Linux x86-64 executor with enough verified scratch for the existing Noble image root, pinned Workerd runtime and run logs. Do not use the current Darwin host for materialization. The prior #294 runtime denied all INET sockets and cannot be reused unchanged. This test needs a private namespace with TCP on loopback only, no external route, no external DNS, and no provider credentials. Use fresh run-owned ports and scratch, and pin the actual runtime manifest/config and teardown scope.
3. Start the reviewed bridge and Workerd with the staged objects using the fixed logical root. Start the scheduler, then one executor. Run the approved negative controls outside the accepted candidate job and confirm the status, forwarding and TABLES read dispositions. For STOP or unknown/mismatched STOP root, require zero TABLES reads. Observe the bound executor from the scheduler before submitting one query.
4. Use the exact typed oracle and native acceptance predicates from #280. Join bridge identity, Worker trace, verified IPC and writer metadata under the new job/stage/task/attempt. Require one executor owning both scans, each with two projected rows, and a terminal completed result of three grouped rows. Keep the fixture's historical job IDs out of the new assertions. Record the teardown receipt by process and listener, plus scratch disposition on success, failure or timeout.

## Retained ELF argument shape

The Worker owner still needs to supply the bridge launch command and the observed private admission path. These commands are argument shapes inside the qualified loopback environment, not a host launch script.

```sh
"$elf" scheduler "$scheduler_port"
"$elf" executor "$scheduler_port" ax-e1 "$flight_port" "$grpc_port" "$bridge_port" "$executor_scratch" "$bindings"
"$elf" client "$scheduler_port"
```

No live execution, new workflow, upload, external runner reservation, or provider action was performed for this setup. The real bridge, runtime/namespace and credential boundary remain untested.
