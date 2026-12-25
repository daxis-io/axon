// Records every scan start, STOP attempt and scan end in a process that no fault case stops.
// Each STOP read passes through here, so a read cannot reach the authority unrecorded.
import {createServer} from "node:http";

const [authority] = process.argv.slice(2);
const starts = [], stops = [], ends = [], refused = [];
const server = createServer(async (request, response) => {
    if (request.url === "/ledger") return response.end(JSON.stringify({starts, stops, ends, refused}));
    const at = Date.now();
    // Only the scan Worker's reports count. A bad request must not end this process, but every
    // refusal is kept, and the proof fails on it. The header names the job even if the body is unreadable.
    const refuse = (status, why) => {
        refused.push({report: request.url.slice(1), job: request.headers["x-axon-proof-job"], why, at});
        console.error(JSON.stringify({observer: why, method: request.method, url: request.url, host: request.headers.host}));
        response.writeHead(status).end();
    };
    if (request.method !== "POST" || !["/scan-start", "/stop", "/scan-end"].includes(request.url)) {
        return refuse(404, "unexpected request");
    }
    let data;
    try {
        const input = [];
        for await (const chunk of request) input.push(chunk);
        data = JSON.parse(Buffer.concat(input));
    } catch (error) {
        return refuse(400, `unreadable report: ${error.message}`);
    }
    if (request.url !== "/stop") {
        (request.url === "/scan-start" ? starts : ends).push({...data, at});
        return response.writeHead(204).end();
    }
    const attempt = {...data, at, status: null, ms: null};
    stops.push(attempt);
    try {
        const reply = await fetch(authority + "/stop-status");
        attempt.status = reply.status;
        const root = reply.headers.get("x-axon-stop-root-v1");
        response.writeHead(reply.status, {"cache-control": "no-store", ...(root ? {"x-axon-stop-root-v1": root} : {})}).end();
    } catch {
        // Without an authoritative answer the scan Worker must stop its scan.
        response.writeHead(502).end();
    }
    attempt.ms = Date.now() - at;
});
server.listen(0, "127.0.0.1", () => console.log(server.address().port));
process.stdin.on("end", () => process.exit()).resume();
