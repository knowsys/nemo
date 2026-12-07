# nemo-cli

The `nmo` command-line tool, which runs Nemo rule programs. It reads the imports, reasons, writes
the exports, and reports errors and warnings.

```
nmo program.rls                        # run, and write the exports into results/
nmo program.rls -P                     # print the results instead of writing files
nmo program.rls -e all -D out/         # write every predicate into out/
nmo program.rls --report timing        # report times and predicate sizes
nmo program.rls --trace "reach(a, c)"  # explain why a fact holds
```

## Usage

```
nmo [OPTIONS] <PROGRAM>...
```

Several program files are combined into one program, in the order given. A relative import is
resolved against the directory of the file that contains it, or against `-I <DIR>` if given. An
import with `resource: ""` reads standard input, and an export with `resource: ""` writes to
standard output.

Reports, logs and diagnostics go to standard error. Standard output is used only for data: printed
results, traces, and the `--report json` document.

`nmo --help` describes every option. The most common ones are:

| option | |
|---|---|
| `-e, --export <MODE>` | which predicates to write: `keep` (the program's `@export`s, the default), `idb` (predicates that rules or facts define), `edb` (predicates that get their facts from imports or `@input`), `all`, `none` |
| `-P, --print[=<MODE>]` | print the results as facts: the `@output` predicates, else the exports, else what rules or facts define; `-P=idb`, `-P=edb` and `-P=all` select as for `--export`. Files are written as `--export` says, also when printing (`-e none -P` only prints) |
| `-D, --export-dir <DIR>` | the directory for exports (default `results`) |
| `-o, --overwrite` | replace existing export and trace files |
| `-g, --gzip` | compress every export with gzip |
| `-I, --import-dir <DIR>` | the directory that relative imports are resolved against |
| `-p, --param <NAME=VALUE>` | set a `@parameter` |
| `--module-root <NAME=DIR>` | make `@use NAME::m` read `DIR/m.rls` |
| `--report <LEVEL>` | `none`, `summary` (the default), `auto`, `timing`, `full` or `json` |
| `-q`, `-v`, `--log <FILTER>` | log less or more; the `NMO_LOG` environment variable sets the default filter |
| `--no-warnings` | hide warnings, and exit with 0 instead of 3 |
| `--trace <FACTS>` | explain why facts hold, separated by `;` |
| `--trace-all` | trace every fact of every output |
| `--trace-output <FILE>` | write the trace as JSON instead of printing it |

## Exit codes

| code | meaning |
|---|---|
| 0 | success |
| 1 | the run failed |
| 2 | invalid command-line arguments |
| 3 | success with warnings |
| 101 | internal error (a bug in Nemo) |