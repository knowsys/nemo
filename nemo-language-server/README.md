# nemo-language-server

A Language Server Protocol server for Nemo programs. It provides diagnostics, an outline, go to
definition, find references, highlighting of occurrences, completion, hover, rename and
formatting.

The `nemo-language-server` binary communicates over standard input and output (`stdio` feature,
the default). The `wasm` feature builds the server without an async runtime, for use in a browser;
[nemo-wasm](../nemo-wasm/README.md) includes it. The
[VS Code extension](https://github.com/knowsys/nemo-vscode-extension) uses both.
