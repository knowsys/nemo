# Nemo for VS Code

Editing support for Nemo rule programs (`.rls`).

Without the language server, the extension provides syntax highlighting, comment toggling, bracket
matching, indentation and snippets. With the language server, it also provides:

| | |
|---|---|
| Diagnostics | errors and warnings with their codes, updated as you type |
| Hover | a predicate's arguments and where its facts come from, a variable's type, and what a builtin computes |
| Go to definition | the facts, rule heads and `@import`s that give a predicate its facts |
| Find references | every place a predicate is named, including directives |
| Highlight | the occurrences of the predicate under the cursor |
| Outline | the statements of the file |
| Rename | a predicate, everywhere it occurs |
| Completion | what fits where the cursor is, also in a statement still being written: predicates with their arguments, variables, parameters, builtins, directives, and an import's or export's formats and options |
| Format | canonical spacing in statements, keeping comments and blank lines |

## Language server

The extension looks for the `nemo-language-server` binary in this order:

1. the `nemo.server.path` setting;
2. `target/release/` and then `target/debug/` in the open workspace;
3. the `PATH`.

In a checkout of this repository, build it with

```
cargo build --release -p nemo-language-server
```

If no server is found, the extension shows a message once and keeps highlighting.

In VS Code for the web, the extension runs the WebAssembly build of the server from
[nemo-wasm](../nemo-wasm/README.md) in a worker instead. There it can only resolve a `@use` of a
file that the editor has open.

## Installing

```
npm install
npx @vscode/vsce package
code --install-extension nemo-0.2.0.vsix --force
```

Packaging first builds the WebAssembly server (`npm run wasm`, which needs
[wasm-pack](https://rustwasm.github.io/wasm-pack/) and the `wasm32-unknown-unknown` target) and the
extension (`npm run compile`). Reload VS Code afterwards. If an older build is installed as
`undefined_publisher.nemo`, uninstall it, as two extensions for `.rls` conflict.

## Development

```
npm install
npm run wasm        # again after changing the engine
npm run compile
```

Press <kbd>F5</kbd> to open a window with the extension loaded. `npm run check-browser` checks that
the bundled browser server responds to an editor.

`syntaxes/nemo.tmLanguage.json` is generated from the engine's definitions. After changing the
builtins, regenerate and check it:

```
python tools/grammar.py
node tools/check-grammar.js
```

`cargo test -p nemo --test integration grammar` fails if the grammar is out of date.

## Known limitations

- Navigation works within one file. Predicates from other files and modules are not found.
- Formatting skips a statement that contains a `%`, since a comment inside it might be lost.
  Comments between statements are kept.
