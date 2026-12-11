// Data in and out without a file system: resources and rows from memory, exports as bytes.
//
// Usage: `wasm-pack build --target nodejs nemo-wasm`,
// then `node nemo-wasm/examples/resources.mjs`.

import { NemoEngine, NemoProgram } from "../pkg/nemo_wasm.js";

const program = NemoProgram.parse(
    `
    @import city from csv { resource: "cities.csv" } .
    @input trip .
    @export large to csv .
    @output visited .
    large(?name, ?people) :- city(?name, ?people), ?people > 1000000 .
    visited(?name) :- trip(?name, ?day), city(?name, ?people) .
    `,
    "cities.rls",
);

const engine = new NemoEngine();

// An `@import` of a resource with a registered name reads the registered content,
// a string or a `Uint8Array`, such as a file that the user picked.
engine.registerResource("cities.csv", "Dresden,563000\nPrague,1357000\nVienna,1973000\n");

// Rows from JavaScript go in as arrays of values, before the program is set or after it,
// to a predicate that the program declares with `@input`.
// A bare word in a CSV file is a name, so the rows name the cities as names too.
// A JavaScript string is a string value, which no name equals, and the join below
// would find nothing for it.
const city = (name) => ({ kind: "iri", value: name });
engine.addRows("trip", [
    [city("Prague"), 1],
    [city("Vienna"), 2],
]);

engine.setProgram(program);
engine.reason();
console.log(engine.rows("visited"));

// The program's exports are serialized into memory, one `Uint8Array` per file name.
const decoder = new TextDecoder();
for (const [name, bytes] of Object.entries(engine.exportFiles())) {
    console.log(`${name}:\n${decoder.decode(bytes)}`);
}

// Any output can be serialized, whether the program exports it or not: as CSV, or in the
// format that is named.
console.log(decoder.decode(engine.exportPredicate("visited")));
console.log(decoder.decode(engine.exportPredicate("visited", "jsonl")));

// Rows given after the program is set are new facts, and the next run continues from them.
engine.addRows("trip", [[city("Dresden"), 3]]);
engine.reason();
console.log(engine.rowCount("visited"), "cities visited");
