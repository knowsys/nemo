# nemo-wasm

WebAssembly bindings for the Nemo rule engine, for browsers and Node.js. The package also contains
the Nemo language server.

```js
import { NemoProgram, NemoEngine } from "nemo-wasm";

const program = NemoProgram.parse(`
    @import p from csv { resource: "data.csv" } .
    @input extra .
    q(?x) :- p(?x, ?y) .
    q(?x) :- extra(?x, ?y) .
`);
console.log(program.ok, program.predicates);

const engine = new NemoEngine();
engine.registerResource("data.csv", "a,1\nb,2\n");
engine.addRows("extra", [["a", 1]]);
engine.setProgram(program);
await engine.reasonAsync();

console.log(engine.rows("q"));
```

## Building

```
wasm-pack build --target web nemo-wasm     # or --target bundler / nodejs
wasm-pack test --node nemo-wasm
```

The Node scripts in `examples/` (`quickstart`, `resources`, `fetch`) run against the `nodejs`
build, for example `node nemo-wasm/examples/quickstart.mjs`.

## The engine

- Input: `registerResource` provides the bytes or text of a file by its name, for an `@import`
  of that resource and for a `@use` of the module in that file (`lib/tc.rls` for
  `@use lib::tc`), `addRows` gives rows to a predicate declared with `@input`,
  `setParameter` sets a `@parameter`, and `registerModule` provides a module by the name that
  a `@use` writes. `unregisterResource` takes a resource back.
  Each of them can be called before or after `setProgram`. Providing a module
  leaves the engine's program as it is, so a module and the program that uses it change
  together: provide the module, then set the program. The engine reads no files, so it finds
  only what it was given.
- Running: `setProgram`, `setProgramText` (the same for a text that is not parsed yet),
  `checkProgram` and `reason`, which reads the imports and
  applies the rules, and the forms of `reason` described below. `checkProgram` reports the
  diagnostics of a program without reading any data. `program` returns the program that was
  set, and `engine.setProgram(engine.program().concat(more))` adds statements to it.
  `discardDerivedFacts` drops the derived facts, so that `reason` derives them again.
- Results: `rows`, `cursor` with `readRows`, `rowCount`, `predicates`, `exportFiles` (the program's
  exports, as `{ "file.csv": Uint8Array, … }`), `exportSpecs` with `exportFile` (one of them) and
  `exportPredicate` (one predicate as CSV).
- Tracing: `trace`, `traceAscii`, `writtenRule`, and `treeForTable` and
  `tableEntriesForTreeNodes`, the queries of the Nemo web application's explanation view.

The engine is synchronous, so run it in a web worker to keep a page responsive. Results are plain
data and can be sent with `postMessage`.

The engine skips the rules, facts and imports that no output needs. The outputs are the `@output` and
exported predicates, or, if the program declares none, every predicate that rules or facts
define. An `@input` predicate is kept too. An import keeps only the columns and rows that the rules
can use, and a SPARQL import that only rules read may not be stored at all. Reading a predicate that
is not kept in full throws. To keep more:

- `keepImportColumns()` to keep every column of the imports;
- `keepPredicates(["p"])` to keep every fact of `p`, as for an `@output`. It also accepts a role:
  `"intensional"`, `"extensional"` or `"all"`. After `setProgram`, `p` gains the facts that the
  program left out, and the next `reason()` reads the imports that were left out and derives the
  rest.

## Remote imports

`reason` does not fetch. If it needs data from the network, it throws with code N6302.

`reasonAsync` fetches the data with the global `fetch`. It sends up to five requests at once, and
retries a request up to five times if the server asks to wait (status 429 or 503) or is overloaded
(status 502 or 504). While it waits, the engine can be read, and the methods that change it throw.

To fetch the data yourself, for example through a proxy or with credentials, use `startReason`. It
returns the requests the engine needs (`id`, `url`, `method`, `headers`, `accept`, `parameters`,
`form`), or `null` when it is done. Pass the responses to `resume([{id, body}, …])`, and a failed
one as `{id, status, message}`. `resume` returns the next requests, or `null`. A failure is final,
so retry before passing it in. `pendingRequests()` lists the open requests, and
`cancelSuspended()` gives up on them.

A response that holds only part of the result must be passed as
`{id, status, message, partial: true}`, without its body. The request then comes back as several
smaller requests when the query allows it, as does a request that was too large for the server
(status 413 or 414). The built-in fetch handles this itself.

Until a started run completes or is discarded, the methods that change the program or the data
throw with code N6304.

## Values

Strings, booleans and doubles are JS strings, booleans and numbers. Integers are numbers up to
±2⁵³ and `BigInt`s beyond. Tuples without a label are arrays. Every other value is an object with a
`kind`:

```
{kind: "iri", value}                 {kind: "literal", lexical, datatype}
{kind: "lang", text, language}      {kind: "tuple", label, elements}
{kind: "float", value}               {kind: "map", label?, pairs}
{kind: "decimal", lexical}           {kind: "null", id}
{kind: "datetime", lexical}          {kind: "date", lexical}
{kind: "time", lexical}              {kind: "duration", lexical}
```

A duration without months has the kind `"daytimeduration"`, and one of months only the kind
`"yearmonthduration"`. These kinds are the names of the types, as `argumentTypes` writes them.

The same forms are accepted as input, except nulls. A number with an integral value is read as an
integer, so an integral double is written `{kind: "double", value}`.

A cursor row is `{entryId, values, terms}`: the entry id by which the explanation view's queries
select the fact, the values in these forms, and the values in Nemo syntax.
`readRows(cursor, limit, forms)` returns `limit` rows, or all that are left if they are fewer,
and `cursor.skip(rows)` moves a cursor to any row without reading the rows before it.
Its `forms` choose what a row has, among `"values"`, `"terms"` and `"parts"`.

The `parts` of a row are for showing its values: each value is an array of the parts of its Nemo
syntax, `{role, type, text, iri?}`. A part's `role` says what it is in the value that it belongs
to: its `"content"`, a `"language"` tag, a `"datatype"`, the `"label"` of a tuple or a map, or
`"punctuation"`. Its `type` is the type of that value as `argumentTypes` writes it, such as
`"int"`, `"string"` or `"date"`, and for a part of an element of a tuple the type of the element.
Its `text` is the part as written, and the content of an IRI, a label and a datatype have the
`iri` that they name. Each IRI is abbreviated by the program's `@prefix` and `@base`
declarations, so `<http://example.org/a>` is `ex:a` in a program that declares `ex:`.
`termParts(value)` returns the parts of any value, such as `{kind: "iri", value: name}` for the
name of a predicate.

## Errors

Methods throw an `Error` whose message is the rendered diagnostics and whose `diagnostics`
property lists them with `code`, `severity`, `message`, `fields`, `labels`, `notes` and `hints`.
The `fields` are the named values of the message, such as the `resource` or the `predicate` that
the problem is about. A label has a `message`, which is empty if the label only marks its place,
and, when it is known, the `range` it points at: `source`, `line` and `column` where the range
starts, `endLine` and `endColumn` just after it, and `lineText`, the content of the line at
which it starts. Lines and columns count from 1, and columns count UTF-16 code units, as the
strings of JavaScript do. `NemoProgram.parse` does not throw: it reports problems in
`program.diagnostics`.

The module's TypeScript declarations describe these objects (`Diagnostic`, `Row`, `Value`,
`TermPart` and the others).

Running out of memory throws a `RuntimeError` (`unreachable`), after which the module cannot be
used. `setPanicHook()` logs panics to the console.

## The language server

`createNemoLanguageServer()` runs the language server over JS objects instead of standard input
and output, so an editor can use it in a web worker:

```js
const [channel, requests, responses] = createNemoLanguageServer();
const reply = await channel.sendRequest({ jsonrpc: "2.0", id: 1, method: "initialize", params: { capabilities: {} } });
for (;;) {
    const message = await requests.getNextRequest();
    if (message === null) break;   // the server has exited
    if (message.id !== undefined) await responses.sendResponse({ jsonrpc: "2.0", id: message.id, result: null });
    else handleNotification(message);
}
```

A `@use` of another file is found only if the editor has opened that file. The
[VS Code extension](https://github.com/knowsys/nemo-vscode-extension) uses this server in the
browser.
