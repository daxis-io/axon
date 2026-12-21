import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";

const bin = "/usr/local/bin/";
const expected = [
  ["supervisor", "axon-count-receiver-supervisor"],
  ["forwarder", "axon-count-loopback"],
  ["receiver", "axon-orders-revenue"],
];
const digest = /^[a-f0-9]{64}$/;
function parseListeners(table) {
  const [header, ...rows] = table.trim().split("\n");
  assert.match(header, /^sl\s+local_address\s+(?:rem_address|remote_address)\s+st\b/);
  const fields = rows.map(row => row.trim().split(/\s+/));
  assert.ok(fields.every(([, local, remote, state]) =>
    /^[0-9A-F]{8}(?:[0-9A-F]{24})?:[0-9A-F]{4}$/.test(local) &&
    /^[0-9A-F]{8}(?:[0-9A-F]{24})?:[0-9A-F]{4}$/.test(remote) && /^[0-9A-F]{2}$/.test(state)));
  return fields.filter(row => row[3] === "0A").map(row => row[1]).sort();
}
const parseProcesses = table => table.trim().split("\n").map(line => {
  const [pid, ppid, state, startTicks, nsPid, exe] = line.split(" ");
  return { pid: Number(pid), ppid: Number(ppid), state, startTicks: Number(startTicks), nsPid: Number(nsPid), exe };
});

export function linuxGuest({ docker, privileged, imageId, ports, record, readLogs }) {
  const inspect = async containerId => {
    assert.match(containerId, digest);
    const [state] = JSON.parse(await docker("inspect", "--type", "container", containerId));
    assert.equal(state.Id, containerId);
    assert.equal(state.Image, imageId);
    return state;
  };

  async function sample(containerId, startLabel, allowStarting = false) {
    const state = await inspect(containerId);
    assert.equal(state.State.Running, true);
    assert.equal(state.Config.Labels["axon-launch"], startLabel);
    const pid = state.State.Pid;
    assert.ok(Number.isSafeInteger(pid) && pid > 0);
    const table = await privileged("bash", "-euc", `
      init=$1
      for pid in "$init" $(cat "/proc/$init/task/$init/children"); do
        stat=$(cat "/proc/$pid/stat")
        set -- \${stat##*) }
        printf '%s %s %s %s %s %s\\n' "$pid" "$2" "$1" "\${20}" \\
          "$(awk '/^NSpid:/ {print $NF}' "/proc/$pid/status")" "$(readlink "/proc/$pid/exe")"
      done`, "_", String(pid));
    const rows = parseProcesses(table);
    assert.ok(rows.length >= 1 && rows.length <= 3);
    assert.equal(rows[0].pid, pid);
    assert.equal(rows[0].nsPid, 1);
    assert.ok(rows.slice(1).every(row => row.ppid === pid));
    assert.ok(rows.every(row => /^[RSD]$/.test(row.state)));
    const processes = expected.flatMap(([role, name]) => {
      const matches = rows.filter(row => row.exe === bin + name);
      if (allowStarting && role !== "supervisor" && matches.length === 0) return [];
      assert.equal(matches.length, 1, role);
      const { pid, ppid, startTicks, nsPid, exe } = matches[0];
      return [{ role, pid, ppid, startTicks, nsPid, exe }];
    });
    assert.equal(processes.length, rows.length);
    assert.equal(processes[0].pid, pid);
    const netns = await privileged("readlink", "/proc/" + pid + "/ns/net");
    assert.match(netns, /^net:\[\d+\]\n$/);
    const inNet = (...args) => privileged("nsenter", "--net=/proc/" + pid + "/ns/net", "--", ...args);
    const listeners = { tcp: parseListeners(await inNet("cat", "/proc/net/tcp")),
      tcp6: parseListeners(await inNet("cat", "/proc/net/tcp6")) };
    const allowed = ports.map(port => "0100007F:" + port.toString(16).toUpperCase());
    assert.deepEqual(listeners, { tcp: allowStarting ? allowed.filter(port => listeners.tcp.includes(port)) : allowed, tcp6: [] });
    const net = await inNet("cat", "/proc/net/dev");
    assert.deepEqual(net.trim().split("\n").slice(2).map(line => line.split(":")[0].trim()), ["lo"]);
    return { pin: { containerId, imageId, startLabel, startedAt: state.State.StartedAt, processes },
      table, netns: netns.trim(), listeners, state };
  }

  async function startPin(containerId, startLabel, entrypoint) {
    const { pin, netns, state } = await sample(containerId, startLabel, true);
    assert.deepEqual([state.Path, ...state.Args], entrypoint);
    const { processes, ...container } = pin;
    return { ...container, netns, supervisor: processes[0], launchId: state.Args[1], profileSha256: state.Args[0] };
  }

  async function stop(frozen, ready) {
    const starting = frozen.identity.started?.pin;
    const launch = starting ?? frozen.identity.launch;
    const sampleNow = await sample(launch.containerId, launch.startLabel, !!starting);
    if (starting) {
      const { processes, ...container } = sampleNow.pin;
      assert.deepEqual({ ...container, netns: sampleNow.netns, supervisor: processes[0],
        launchId: sampleNow.state.Args[1], profileSha256: sampleNow.state.Args[0] }, starting);
    } else {
      assert.deepEqual(sampleNow.pin, ready.pin);
      assert.equal(sampleNow.netns, ready.netns);
    }
    const pins = sampleNow.pin.processes.map(({ pid, startTicks }) => ({ pid, startTicks }));
    // A pidfd keeps TERM bound to the sampled supervisor even across PID reuse or a restart.
    const done = Promise.withResolvers();
    const guard = execFile("sudo", ["-n", "python3", "-c", `
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

pins = json.loads(sys.argv[1])

def read_identity(pid):
    raw = Path(f"/proc/{pid}/stat").read_text()
    prefix, stat = raw.rsplit(") ", 1)
    return {"pid": int(prefix.split(" ", 1)[0]), "startTicks": int(stat.split()[19])}

pid = pins[0]["pid"]
pidfd = os.pidfd_open(pid)
before = [read_identity(pin["pid"]) for pin in pins]
if before != pins:
    sys.exit("process identity changed before signal")
net = os.open(f"/proc/{pid}/ns/net", os.O_RDONLY)
print(os.readlink(f"/proc/self/fd/{net}"), flush=True)
if sys.stdin.readline().strip() != "stop":
    sys.exit("shutdown not authorized")
if [read_identity(pin["pid"]) for pin in pins] != before:
    sys.exit("process identity changed at signal")
signal.pidfd_send_signal(pidfd, signal.SIGTERM)
poll = select.poll()
poll.register(pidfd, select.POLLIN)
if not poll.poll(60000):
    sys.exit("supervisor still running")

def observe(process):
    try:
        after = read_identity(process["pid"])
    except FileNotFoundError:
        return {**process, "absent": True, "afterStartTicks": None}
    if after != process:
        sys.exit("host PID reused")
    return {**process, "absent": False, "afterStartTicks": after["startTicks"]}

for _ in range(100):
    observations = [observe(process) for process in before]
    if all(row["absent"] for row in observations):
        break
    time.sleep(0.05)
else:
    sys.exit("original host processes still present")
tables = [subprocess.check_output(
    ["nsenter", f"--net=/proc/self/fd/{net}", "--", "cat", path], pass_fds=(net,), text=True
) for path in ("/proc/net/tcp", "/proc/net/tcp6")]
print(json.dumps({"supervisorExited": True, "processObservations": observations, "tables": tables}))
    `, JSON.stringify(pins)], { timeout: 75_000 }, (error, stdout) => done.resolve({ error, stdout }));
    guard.stdin.on("error", () => {});
    try {
      const first = await Promise.race([once(guard.stdout, "data").then(([chunk]) => chunk.toString()),
        done.promise.then(({ error }) => { throw error ?? new Error("missing network pin"); })]);
      assert.equal(first.trim(), sampleNow.netns);
      guard.stdin.end("stop\n");
      const { error, stdout } = await done.promise;
      if (error) throw error;
      const [, report] = stdout.trimEnd().split("\n");
      const { supervisorExited, processObservations, tables: [tcp, tcp6] } = JSON.parse(report);
      const listenersAfter = { tcp: parseListeners(tcp), tcp6: parseListeners(tcp6) };
      const waitOutput = await docker("wait", launch.containerId);
      assert.equal(waitOutput.trim(), "0");
      await record("linux-shutdown.json", { sampleAtSignal: sampleNow.table, netns: sampleNow.netns,
        waitOutput, signal: "SIGTERM", supervisorExited, processObservations, socketTables: { tcp, tcp6 }, listenersAfter });
      const state = (await inspect(launch.containerId)).State;
      assert.equal(state.Pid, 0);
      assert.equal(state.StartedAt, launch.startedAt);
      assert.ok(Date.parse(state.FinishedAt) >= Date.parse(state.StartedAt));
      const logs = await readLogs(launch.containerId);
      const reports = logs.split("\n").filter(line => line.startsWith("count receiver supervisor: children stopped: "));
      assert.equal(reports.length, 1);
      return { ...frozen, running: state.Running, exitCode: state.ExitCode, oomKilled: state.OOMKilled,
        waitReport: reports[0].slice("count receiver supervisor: ".length),
        supervisorExited, processObservations, observedProcesses: sampleNow.pin.processes,
        listenersAfter, finishedAt: state.FinishedAt, logs };
    } finally {
      guard.stdin.end();
      await done.promise;
    }
  }

  return { inspect, sample, startPin, stop };
}
