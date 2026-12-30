// Wraps the real Worker in one isolate for reclaim-io.mjs. Its bindings are workerd's own.
import leaf from "./index.js";

let events = [];
let frozen = false;
const note = (event, detail) => events.push({ event, detail });
globalThis.axonTrace = (event, id) => note(event, id);
addEventListener("unhandledrejection", ({ reason }) => note("unhandledrejection", String(reason)));

// Real timers, but those started while frozen are late, so that another request can stop the work
// first: the 1 s STOP timeout far too late, the work's own deadline by 800 ms.
const { setTimeout, clearTimeout } = globalThis;
globalThis.setTimeout = (callback, ms) =>
    setTimeout(callback, !frozen ? ms : ms === 1000 ? 3_600_000 : ms + 800);
globalThis.clearTimeout = (timer) => {
    try {
        clearTimeout(timer);
        note("clearTimeout", "returned");
    } catch (error) {
        note("clearTimeout", `threw ${error}`);
        throw error;
    }
};

// Records what workerd says when a stream reader is cancelled, from whichever request does it.
const { cancel } = ReadableStreamDefaultReader.prototype;
ReadableStreamDefaultReader.prototype.cancel = function (...args) {
    try {
        const cancelled = cancel.apply(this, args);
        note("cancel", "called");
        cancelled.then(() => note("cancel", "resolved"), (error) => note("cancel", String(error)));
        return cancelled;
    } catch (error) {
        note("cancel", `threw ${error}`);
        throw error;
    }
};

export default {
    async fetch(req, env, ctx) {
        switch (new URL(req.url).pathname) {
        case "/_test/freeze": frozen = true; return new Response();
        case "/_test/thaw": frozen = false; return new Response();
        case "/_test/events": return Response.json(events);
        case "/_test/clear": events = []; return new Response();
        default: return new leaf(ctx, env).fetch(req);
        }
    },
};
