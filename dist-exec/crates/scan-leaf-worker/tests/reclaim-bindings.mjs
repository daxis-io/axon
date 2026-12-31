// Wraps the real Worker in one isolate for reclaim-io.mjs. Its bindings are workerd's own.
import leaf from "./index.js";

// Never cleared: a late event from one case must still fail the run.
const events = [];
const note = (event, detail) => events.push({ event, detail });
globalThis.axonTrace = note;
addEventListener("unhandledrejection", ({ reason }) => note("unhandled_rejection", String(reason)));

// Timers are real, but those started while `late` is set fire late, so that another request can
// stop the work first: the STOP timeout (the only 1000 ms timer) and the work's own deadline.
// Each has an ID, so a test can follow one timer.
let late;
let timers = 0;
const { setTimeout, clearTimeout } = globalThis;
globalThis.setTimeout = (callback, ms) => {
    const kind = ms === 1000 ? "stop" : "deadline";
    const delay = ms + (late?.[kind] ?? 0);
    const id = ++timers;
    if (late) note("late_timer_set", { kind, id, due: Date.now() + delay });
    return setTimeout(() => {
        note("timer_fired", { kind, id });
        try {
            callback();
        } catch (error) {
            note("timer_threw", String(error));
            throw error;
        }
    }, delay);
};
globalThis.clearTimeout = (timer) => {
    try {
        clearTimeout(timer);
        note("timer_cleared");
    } catch (error) {
        note("timer_clear_refused", String(error));
        throw error;
    }
};

// Records what workerd says when a stream reader is cancelled, from whichever request does it.
const { cancel } = ReadableStreamDefaultReader.prototype;
ReadableStreamDefaultReader.prototype.cancel = function (...args) {
    note("cancel_called");
    try {
        const cancelled = cancel.apply(this, args);
        cancelled.then(() => note("cancel_settled"), (error) => note("cancel_refused", String(error)));
        return cancelled;
    } catch (error) {
        note("cancel_refused", String(error));
        throw error;
    }
};

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);
        switch (url.pathname) {
        case "/_test/late": {
            const of = (kind) => Number(url.searchParams.get(kind));
            late = { stop: of("stop"), deadline: of("deadline") };
            return new Response();
        }
        case "/_test/on-time": late = undefined; return new Response();
        case "/_test/events": return Response.json(events);
        default:
            if (req.headers.has("x-test-abort-body")) {
                // Every byte arrives, then the read fails with the message worker's `ByteStream`
                // takes for the end of the body.
                const bytes = new Uint8Array(await req.arrayBuffer());
                let sent = false;
                req = new Request(req, { body: new ReadableStream({
                    pull(controller) {
                        if (sent) controller.error(new Error("aborted"));
                        else controller.enqueue(bytes);
                        sent = true;
                    },
                }) });
            }
            return new leaf(ctx, env).fetch(req);
        }
    },
};
