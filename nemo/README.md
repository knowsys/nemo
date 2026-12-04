# nemo

The Nemo rule engine as a Rust library. It parses and checks programs, reasons over them, gives
access to the results, and traces why facts hold. Tables are stored by
[nemo-physical](../nemo-physical/README.md), and imports and exports are handled by
[nemo-io](../nemo-io/README.md).

## Features

- `http`: fetch remote resources over HTTP(S). An engine built with this feature uses this client
  by default.
- `parquet`: import and export Parquet files.

`Engine::set_client` sets the client that fetches remote data. The `start_*` methods
(`start_load`, `start_reason`, …) do not send requests. They return them, and `resume` takes the
responses.

## Examples

Run an example with `cargo run -p nemo --example <name>`.

| name | shows how to |
|---|---|
| `quickstart` | parse a program, reason, and read typed rows |
| `construct` | build a program from text, with macros, and with builders |
| `diagnostics` | check a program without running it |
| `trace` | explain why a fact holds |
| `incremental` | add rows or statements after reasoning, or replace the program |
| `modules` | use one module twice over different data |
| `parameters` | set the parameters of a program |
| `remote` | fetch remote imports through `set_client`, or through `start_load` and `resume` |
| `cancel` | stop a run from another thread and continue it |
| `cursor` | read a large predicate in bounded memory, and export into memory |

Nemo is also available as the command-line tool `nmo` ([nemo-cli](../nemo-cli/README.md)), in
Python ([nemo-python](../nemo-python/README.md)), and in JavaScript
([nemo-wasm](../nemo-wasm/README.md)).
