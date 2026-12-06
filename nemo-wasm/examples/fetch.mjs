// Remote imports: `reasonAsync` fetches them, or the page fetches them itself.
//
// Usage: `wasm-pack build --target nodejs nemo-wasm`,
// then `node nemo-wasm/examples/fetch.mjs`.
// The example reaches no network: it replaces the global `fetch` by one that serves from memory.

import { NemoEngine, NemoProgram } from "../pkg/nemo_wasm.js";

const program = NemoProgram.parse(
    `
    @import city from csv { resource: "https://example.org/cities.csv" } .
    large(?name) :- city(?name, ?people), ?people > 1000000 .
    `,
    "cities.rls",
);

const served = new Map([
    ["https://example.org/cities.csv", "Dresden,563000\nPrague,1357000\nVienna,1973000\n"],
]);
globalThis.fetch = async (url) => {
    console.log("fetching", url);
    const body = served.get(url);
    return body === undefined ? new Response("", { status: 404 }) : new Response(body);
};

// The synchronous `reason` does not fetch. It throws.
const unfetched = new NemoEngine();
unfetched.setProgram(program);
try {
    unfetched.reason();
} catch (error) {
    console.log("reason:", error.diagnostics[0].code);
}

// `reasonAsync` sends the requests through the global `fetch` and resolves at the fixpoint.
const fetching = new NemoEngine();
fetching.setProgram(program);
await fetching.reasonAsync();
console.log("reasonAsync:", fetching.rowCount("large"), "large cities");

// `startReason` returns the requests instead, for a page that fetches in its own way,
// such as through a proxy or with credentials. The run is suspended, having read no import,
// until `resume` has a response to each request.
const engine = new NemoEngine();
engine.setProgram(program);
let pending = engine.startReason();
while (pending !== null) {
    const responses = pending.map(({ id, url }) => {
        const body = served.get(url);
        return body === undefined ? { id, status: 404, message: "not served" } : { id, body };
    });
    pending = engine.resume(responses);
}
console.log("startReason and resume:", engine.rowCount("large"), "large cities");
