// The barrier names refer to operations on the real request path.
const all = ["guest", "authority", "leaf"];
export const fixed = {
    normal: ["joined_image_query", "joined_image_list", "joined_image_struct", "joined_image_map",
        "joined_image_nested", "joined_image_upload_busy"],
    network: ["joined_image_network"],
    measure: ["joined_image_gib", "joined_image_sort", "joined_image_join", "joined_image_sort_random_text"],
    deadline: ["joined_image_publish_deadline"],
    refused: ["joined_image_dictionary", "joined_image_wide_views"],
};

// Documents local workerd. It is not part of the proof and is the only group that keeps Docker's restart policy.
export const demonstration = "workerd-restart-demo";
fixed[demonstration] = ["local_workerd_restarts_failed_guest"];

export const groups = {
    // Drop the Runner's Docker monitoring connection while the guest stays alive.
    contact: [["planning", ["contact"]]],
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
        // This kill lands before the request is sent. At before-publish the gate already holds it.
        ["publish-start", ["guest"]],
        ["before-publish", [...all, "stop"]],
        ["committed", all],
    ],
};

export const debuggerPoints = new Set([
    "publish-start", "compute", "finish-running", "compaction", "cancel-joining", "retry-committed", "retry-uncommitted", "busy-wait", "before-stop",
]);

export function cases(group) {
    const faults = groups[group].flatMap(([point, victims]) => victims.map(victim => ({
        name: `${point}--${victim}`, point: point === "last-part" ? "put-before" : point, victim, moment: point,
    })));
    return [...faults.filter(fault => fault.victim !== "authority"), ...faults.filter(fault => fault.victim === "authority")];
}

// A group passes only when each of these names has passed.
export function expected(group) {
    return fixed[group] ?? cases(group).flatMap(({name}) => [name, name + "-next", name + "-recovery"]);
}
