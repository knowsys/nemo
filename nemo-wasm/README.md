# nemo-wasm — WebAssembly bindings for the Nemo rule engine

```js
import { NemoProgram, NemoEngine } from "nemo-wasm";

const program = NemoProgram.parse(`
    @import p from csv { resource = "data.csv" } .
    @input extra .
    q(?x) :- p(?x, ?y) .
    q(?x) :- extra(?x, ?y) .
`);
console.log(program.ok, program.predicates);   // inspection fetches nothing

const engine = new NemoEngine();
engine.addResource("data.csv", bytesOrString); // a browser has no filesystem
engine.addModule("lib::tc", text);             // read by `@use lib::tc`
engine.importRows("extra", [["a", 1]]);        // rows of an `@input`, from JS
engine.setParameter("limit", 3);               // the value of `@parameter $limit`
await engine.loadAsync(program);               // remote imports fetched
await engine.reasonAsync();                    // bound imports fetched

engine.rows("q");                              // Array of Arrays of values
const cursor = engine.cursor("q");              // bounded paging
while (!cursor.done) engine.readChunk(cursor);     // [{entryId, values, terms}, …]
engine.exportTables();                         // { "out.csv": Uint8Array, … }
engine.exportPredicate("q");                   // CSV bytes of any predicate
```

The engine is synchronous: a call returns when it is done, so run it
in a web worker and the main thread stays live. Results are plain
structured-cloneable data, so `postMessage` carries them. Only fetching
remote data is asynchronous.

## Remote imports

The synchronous methods do not fetch. A method that needs data from
the network (`load`, `extend` or `reload` with remote imports, `reason`
with a bound SPARQL import) throws code N6302 and changes nothing.

The async methods `loadAsync`, `extendAsync`, `reloadAsync` and
`reasonAsync` fetch it: they send the requests through the global
`fetch` (a window's, a worker's, or Node's), at most five at a time,
send a request again if the server asks to wait (429, 503) or is
overloaded (502, 504), up to five times, and pass the responses to the
engine until the method completes. They resolve when it does, and
reject with what the method throws otherwise. While requests are out,
the engine still serves reads (`count`, `rows`, cursors), and the
methods that would change it throw.

To fetch another way, through a proxy or with credentials, call the
method's `start` form (`startLoad`, `startExtend`, `startReload`,
`startReason`). It returns `null` once done, or the requests the method
is suspended for (`id`, `url`, `method`, `headers`, `accept`,
`parameters`, `form`), which `pendingRequests()` also lists. Fetch them
and pass the responses to `resume([{id, body}, …])`, a failed one as
`{id, status, message}`. It returns the requests the method is suspended
for next, or `null`, and throws for an id that `pendingRequests()` does
not list. A failure is final, so retry before passing it in. A 413, or a
response the endpoint cut off partway, makes the engine split a bound
import's request if it can. So does a successful response holding only
part of the result, which Virtuoso marks with status 206 or the headers
`X-SQL-State` and `X-SPARQL-MaxRows`: pass it as
`{id, status, message, partial: true}` rather than with its body, so
that no partial result is imported. The built-in fetch does this itself.
In a browser, Virtuoso's headers are visible only if the endpoint
exposes them to scripts (CORS).
While a method is suspended, the methods that would change the program
or the data throw code N6304, until it completes or `discardPending()`
drops it. A resource registered with `addResource` is read without a request.

## The explanation viewer

The queries of the explanation viewer of nemo-web (nev) use that
viewer's protocol: plain camelCase objects, terms in term syntax, rules
by statement index.

- `treeForTable({predicate, tableEntries?})` — the selected facts, their
  derivation expanded by the engine: a node per fact set, connected by
  the rule deriving it (`childInformation: {rule, children}`).
- `tableEntriesForTreeNodes({predicate, tableEntries?, childInformation?})`
  — the tree the query shapes, one entry per node (`addressInTree`)
  with the facts consistent with all of its constraints.

A selection (`tableEntries.queries`) holds entry ids — the `entryId` of
a cursor row — or term lists in term syntax, as `"<a>, 3"`;
`tableEntries.pagination` slices a node. An expanded node's children
are its rule's positive premises, then one per negated literal listing
the negated predicate's facts.

`rule(id)` returns the rule a statement index names — `{rule, text, name,
source: {file, start, end, line, column}}` — so an editor can jump to
it. `trace(facts)` explains facts by their derivations: per fact its
node, whose `rule` is the rule and whose `premises` are the premises'
nodes, so a derivation walks like a tree; `traceAscii(facts)` renders
them as trees.

Loading keeps only the columns and rows of an import that the rules can
use, and a SPARQL import that only rules read may not be stored at all:
its endpoint is asked during reasoning for just the facts that the rules
look up. Reading such an import throws, and its facts have no entry ids
for a tree query to select. Before `load`, `retainImportColumns()` keeps
every column of the imports, which a trace names facts by, and
`treatAsOutputs(["p"])` keeps every fact of `p`, as for an `@output`,
fetching a SPARQL import whole. It also takes a role: `"derived"`,
`"extensional"` or `"all"`.

## The language server in the browser

`createNemoLanguageServer()` returns three handles — `[channel,
requests, responses]` — carrying the Language Server Protocol over
plain objects instead of standard streams, so an editor in a web worker
gets diagnostics, completion, hover, rename, and formatting with no
native process:

```js
const [channel, requests, responses] = createNemoLanguageServer();
const reply = await channel.sendRequest({ jsonrpc: "2.0", id: 1, method: "initialize", params: { capabilities: {} } });
for (;;) {                                     // the server's own messages
    const message = await requests.getNextRequest();
    if (message === null) break;               // the server exited
    if (message.id !== undefined) await responses.sendResponse({ jsonrpc: "2.0", id: message.id, result: null });
    else handleNotification(message);          // textDocument/publishDiagnostics, ...
}
```

A document is what the editor sends in `textDocument/didOpen`; a
program's `@use` of another file resolves only if that file was opened
too, since the browser has no filesystem to read it from. The VS Code
extension in `nemo-vscode` runs it as its browser entry.

## Values

Lossless primitives cross bare: `string`, `boolean`, doubles as
`number`, integers as `number` within ±2⁵³ and `BigInt` beyond,
unlabeled tuples as `Array`s. Everything else is a plain tagged object:
`{kind: "iri", value}`, `{kind: "lang", text, language}`,
`{kind: "float", value}`, `{kind: "decimal", lexical}`,
`{kind: "datetime", lexical}`, `{kind: "date", lexical}`,
`{kind: "time", lexical}`, `{kind: "duration", lexical}` (any of the
three duration types), `{kind: "literal", lexical, datatype}`,
`{kind: "tuple", label, elements}`, `{kind: "map", label?, pairs}`,
`{kind: "null", id}`, its id the null's number as `_:0` writes it.
The same forms feed back in, except a null, which no term denotes,
with one JS-forced rule: a bare `number` with an integral value is an
*integer* term. An
integral double is written `{kind: "double", value}`, since JS cannot
tell `5` from `5.0`.

A cursor row is `{entryId, values, terms}`: its entry id, its values in
these forms, and the same values in term syntax, the text a results
table shows.

## Errors

`load`/`reason`/reads throw an `Error` whose message is the full
rendering (source snippets included) and whose `diagnostics` property
carries structured entries: `code`, `severity`, `message`, resolved
`labels` (`source`, `line`, `column`), `notes`, `hints`.
`NemoProgram.parse` never throws — it is total, reporting through
`program.diagnostics`; `engine.check(program)` collects everything
without loading data.

Running out of memory traps: the call throws a `RuntimeError`
(`unreachable`), or the worker's `error` event fires where nothing
catches it, and the module must not be used again. Stable Rust has no
hook to report it more precisely. `setPanicHook()` routes panics to the
console with their message.

## Building and testing

```
wasm-pack build --target web nemo-wasm     # or --target bundler / nodejs
wasm-pack test --node nemo-wasm            # the real test suite
```

The Node scripts in `examples/` (`quickstart`, `resources`, `fetch`)
run against the `nodejs` target, as `node nemo-wasm/examples/quickstart.mjs`.
