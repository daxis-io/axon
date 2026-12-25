// The promises each job must keep, as plain rules over recorded evidence.
export const STOP_CAP = 16;
// The scan Worker reads STOP again once ten seconds have passed. Allow for one paced read and a slow runner.
export const READS_AFTER_STOP_MS = 10_000 + 3_000;
export const TAIL_MS = 120_000;

const endings = {
    "planning": "guest_gate_conflict", "batch": "guest_scan_stopped", "compute": "guest_gate_conflict",
    "put-before": "guest_gate_conflict", "put-after": "guest_gate_conflict", "before-publish": "guest_gate_conflict",
};

export function startViolations(job) {
    const found = [], ids = new Set(job.starts.map(({id}) => id));
    const allowed = job.app ? 1 : 0;
    if (job.starts.length !== allowed || ids.size !== allowed) {
        found.push(`Docker started ${job.starts.length} times across ${ids.size} guests, expected ${allowed}`);
    }
    if (job.app && !ids.has(job.app.id)) found.push("the observed guest has no start event");
    return found;
}

export function exitViolations(job) {
    const found = [];
    const own = job.exits.filter(({id}) => id === job.app?.id);
    if (own.length !== (job.app ? 1 : 0) || own.length !== job.exits.length) {
        found.push(`Docker recorded ${job.exits.length} guest exits, ${own.length} of them for the observed guest`);
    }
    if (own.some(({code, unread}) => unread && code !== 137)) found.push("the guest's exit output could not be read");
    if (job.scenario?.victim === "guest" && job.hit) {
        const killed = job.kills.find(({id, signal}) => id === job.app?.id && signal === "9");
        if (own[0]?.code !== 137 || !killed || killed.at > own[0].at) found.push("the guest did not die from SIGKILL");
    }
    return found;
}

export function runs(job, ledger) {
    const byRun = new Map();
    const of = ({run, send}) => byRun.get(run) ?? byRun.set(run, {run, send, starts: [], stops: [], ends: []}).get(run);
    for (const start of ledger.starts) if (start.job === job.id) of(start).starts.push(start);
    for (const stop of ledger.stops) if (stop.job === job.id) of(stop).stops.push(stop);
    for (const end of ledger.ends) if (end.job === job.id) of(end).ends.push(end);
    return [...byRun.values()];
}

// A fault excuses a scan's missing records only if the scan was open on the very process that was
// killed. Process IDs decide that, not the time. `start` is the scan Worker's own first record.
function openOnVictim(job, sent, start) {
    // A scan Worker that could not record its scan was there, whatever the fault did.
    if (!job.hit || !sent || sent.unrecorded) return false;
    const {victim} = job.scenario;
    // In STOP and lost-contact cases nothing is killed, so the guest's own end cuts its scans off.
    const killedAt = job.killedAt ?? job.exits[0]?.at;
    if (killedAt === undefined || sent.outcome === "complete" || (sent.run && sent.status !== 200)) return false;
    // The stream had already broken before the kill, or the guest had already asked again.
    if (sent.outcomeAt < killedAt) return false;
    const again = [...job.sends.values()].some(other => other.at > sent.at && other.at <= killedAt
        && other.scan.scan === sent.scan.scan && other.scan.slice === sent.scan.slice);
    if (again) return false;
    if (victim === "leaf") {
        // The gate outlives the scan Worker, so it must have seen an answered stream break.
        if (start) return start.instance === job.killed && (!sent.run || sent.outcome === "cut");
        // No scan Worker took this request. That can only happen while there was none.
        return !sent.run && sent.status !== 200 && sent.at <= job.healthy && !(sent.repliedAt < killedAt);
    }
    if (victim === "authority") return sent.gate === job.killed;
    // One guest sent every scan of this job, and it is gone.
    return true;
}

// The scans that a fault really cut off.
export const scansCutOff = (job, ledger) => runs(job, ledger).filter(({send, starts, ends}) =>
    !ends.length && openOnVictim(job, job.sends.get(send), starts[0]));

// No fault excuses a refused report, not even one that a kill cut off halfway.
export const refusals = (job, ledger) => ledger.refused.filter(one => one.job === job.id)
    .map(({report, why}) => `the observer refused a ${report} report: ${why}`);

export function scanViolations(job, ledger) {
    const found = refusals(job, ledger), scans = runs(job, ledger);
    for (const {unrecorded} of job.sends.values()) {
        if (unrecorded) found.push(`a scan Worker could not record the ${unrecorded} of its scan`);
    }
    for (const {run, send, starts, stops, ends} of scans) {
        const sent = job.sends.get(send);
        const calls = stops.map(({call}) => call).sort((a, b) => a - b);
        const most = Math.max(calls.length, ...calls, ...ends.map(end => end.calls));
        if (!sent) found.push("a scan ran without a recorded send");
        if (starts.length !== 1) found.push(`a scan has ${starts.length} start records`);
        if (sent?.run && sent.run !== run) found.push("a scan's records and its answer carry different run IDs");
        if (most > STOP_CAP) found.push(`a scan made ${most} STOP attempts, above ${STOP_CAP}`);
        if (calls.some((call, i) => call !== i + 1) || ends.some(end => end.calls !== calls.length)) {
            found.push(`STOP report missing: recorded ${calls.join()} of ${ends[0]?.calls ?? "unknown"}`);
        }
        if (ends.length && !stops.length) found.push("a scan ended without any STOP attempt");
        if (ends.length > 1) found.push("a scan ended twice");
        if (!ends.length && !openOnVictim(job, sent, starts[0])) {
            const survivor = job.killed && job.scenario.victim === "leaf" && starts[0] && starts[0].instance !== job.killed;
            found.push(`scan end report missing${sent?.outcome === "complete" ? " for a completed scan" :
                survivor ? " for a scan on the replacement Worker" : ""}`);
        }
        if (ends.length && sent?.outcome === "complete" && !["success", "failure"].includes(ends[0].outcome)) {
            found.push(`a completed scan was recorded as ${ends[0].outcome}`);
        }
    }
    for (const [send, sent] of job.sends) {
        const started = scans.some(scan => scan.send === send && (!sent.run || scan.run === sent.run));
        if (!started && !openOnVictim(job, sent)) found.push("scan records missing for a request that no fault cut off");
    }
    return found;
}

// STOP blocks admission and publishing at once. A running scan may start reads for about ten
// more seconds. Everything ends by the deadline plus two minutes.
export function stopViolations(job, row, ledger) {
    if (job.scenario?.victim !== "stop" || !job.stoppedAt) return [];
    const found = [], {point} = job.scenario;
    if (row.state !== "Stopped") found.push(`STOP left the job ${row.state}`);
    if (job.refusedAdmission !== "stopped") found.push("STOP did not refuse a new admission");
    // The charges were read at the moment STOP took effect, with one valid charge waiting.
    if (job.atStop?.state.join() !== "Active,Stopped") found.push("the charges were not read at the STOP transition");
    if (JSON.stringify(row.counts) !== JSON.stringify(job.atStop?.counts)) found.push("work was authorized after STOP");
    if (job.atStop?.charge !== "not_active") found.push(`a valid charge after STOP was answered ${job.atStop?.charge}`);
    if (point === "before-publish" && job.publishStatus !== 409) found.push("STOP did not refuse the waiting publish");
    const exit = job.exits[0];
    if (exit?.code !== 1 || !exit.lines.includes(endings[point])) {
        found.push(`the guest ended with ${exit?.code} ${exit?.lines.at(-1)}, expected ${endings[point]}`);
    }
    if (job.timeline.some(({event, running, at}) => event === "runner-destroy-called" && running && !(at > exit?.at))) {
        found.push("the Runner's destroy could explain the ending");
    }
    if (!(job.confirmedAt <= job.deadline + TAIL_MS)) found.push("the stop was not confirmed by the deadline plus two minutes");
    const scans = runs(job, ledger);
    for (const {ends} of scans) {
        for (const end of ends) {
            if (end.at > job.stoppedAt && end.outcome === "success") found.push("a scan ignored STOP and finished");
            const late = Math.max(0, ...end.reads) - job.stoppedAt;
            if (late > READS_AFTER_STOP_MS) found.push(`a scan started a read ${late} ms after STOP`);
        }
    }
    if (point === "batch") {
        const target = scans.find(({send}) => send === job.batchSend), end = target?.ends[0];
        const told = target?.stops.find(({status}) => status === 423);
        if (!told) found.push("STOP never reached the targeted scan");
        // Otherwise the case would not show how long a running scan may continue.
        if (end && !end.reads.some(at => at > job.stoppedAt)) found.push("the targeted scan had no reads left at STOP");
        if (end?.outcome !== "failure" || end.code !== "stopped") {
            found.push(`the targeted scan ended with ${end?.outcome} ${end?.code}, expected failure stopped`);
        } else if (!(told?.at <= end.at && end.at <= exit?.at)) {
            found.push("the scan did not end between reading STOP and the guest's exit");
        }
    }
    return found;
}

export function violations(job, row, ledger) {
    const found = [...startViolations(job), ...exitViolations(job), ...scanViolations(job, ledger), ...stopViolations(job, row, ledger)];
    for (const observed of [job.debits, job.storageSends]) {
        for (const [kind, units] of Object.entries(observed)) {
            const spent = row.counts[kind] ?? 0;
            if (spent < units) found.push(`${kind}: ${units} observed, ${spent} authorized`);
            if (spent > row.limits[kind]) found.push(`${kind}: the authority exceeded its limit`);
        }
    }
    return [...new Set(found)];
}
