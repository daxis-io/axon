// The barrier names refer to operations on the real request path.
const all = ["guest", "authority", "leaf"];
export const groups = {
    launch: [
        ["admitted", ["authority", "leaf"]],
        ["armed", ["authority", "leaf"]],
        ["before-bind", all],
    ],
    scan: [
        ["planning", [...all, "stop"]],
        ["batch", [...all, "stop"]],
    ],
    compute: [
        ["compute", [...all, "stop"]],
        ["finish-running", all],
        ["compaction", ["guest"]],
        ["cancel-joining", all],
    ],
    retry: [
        ["retry-committed", all],
        ["retry-uncommitted", all],
        ["busy-wait", all],
        ["before-stop", all],
    ],
    publish: [
        ["put-before", [...all, "stop"]],
        ["put-after", [...all, "stop"]],
        ["last-part", all],
        ["before-publish", [...all, "stop"]],
        ["committed", all],
    ],
};

export const debuggerPoints = new Set([
    "compute", "finish-running", "compaction", "cancel-joining", "retry-committed", "retry-uncommitted", "busy-wait", "before-stop",
]);

export function cases(group) {
    const faults = groups[group].flatMap(([point, victims]) => victims.map(victim => ({
        name: `${point}--${victim}`, point: point === "last-part" ? "put-before" : point, victim, moment: point,
    })));
    // An unsafe authority stop ends its group. Exercise the other victims and STOP first.
    return [...faults.filter(fault => fault.victim !== "authority"), ...faults.filter(fault => fault.victim === "authority")];
}
