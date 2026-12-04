# nemo-python

Python bindings for the Nemo rule engine, as the module `nmo`.

```python
import nmo

program = nmo.Program.parse("""
    @input parent .
    parent(alice, bob) . parent(bob, carol) .
    ancestor(?x, ?y) :- parent(?x, ?y) .
    ancestor(?x, ?z) :- parent(?x, ?y), ancestor(?y, ?z) .
""")
assert program.ok

engine = nmo.Engine()
engine.import_rows("parent", [(nmo.Iri("carol"), nmo.Iri("dave"))])
engine.load(program)
engine.reason()

print(engine.rows("ancestor"))
```

## Building

In `nemo-python/`, inside a virtualenv:

```
pip install maturin
maturin develop --release
pytest tests/
```

The scripts in `examples/` (`quickstart`, `values`, `diagnostics`, `incremental`, `dataframes`)
run against the built module, for example `python examples/quickstart.py`.

## The engine

- Input: `import_rows` gives rows to a predicate declared with `@input`, before or after `load`.
  `add_resource` provides the bytes of an `@import` resource, `set_parameter` sets a `@parameter`,
  and `add_module` and `add_module_root` provide the modules of `@use`.
- Running: `load`, `extend`, `reload`, `check` and `reason`. `reason` releases the GIL. Ctrl-C, or
  `cancel()` from another thread, stops a run, and calling `reason()` again continues it.
- Results: `rows`, `cursor` (in bounded memory), `count`, `predicates`, and `export(directory)` for
  the program's exports. `arrow_stream`, `to_arrow` and `to_pandas` return a predicate as a
  dataframe, in which columns of only integers, doubles or booleans are native arrays and all
  other columns are text.
- Tracing: `trace`, `trace_ascii`, `tree_for_table` and `table_entries_for_tree_nodes`.

A relative `@import` resource is resolved against the directory of the program file
(`Program.parse_file`), or the working directory for a parsed text. `set_import_directory`
changes this.

Remote imports (HTTP and SPARQL) are fetched by `load` and `reason`, which retry on 429, 502, 503
and 504. A cancelled load changes nothing. A run cancelled while it waits for the network stays
suspended: `reason()` continues it, and `discard_pending()` drops it.

Loading skips the rules, facts and imports that no output needs. The outputs are the `@output` and
exported predicates, or, if the program declares none, every predicate that rules or facts
define. An `@input` predicate is kept too. An import keeps only the columns and rows that the rules
can use, and a SPARQL import that only rules read may not be stored at all. Reading a predicate that
is not kept in full raises an error. To keep more:

- `retain_import_columns()`, before `load`, to keep every column of the imports;
- `keep(["p"])` to keep every fact of `p`, as for an `@output`. It also accepts a role:
  `"intensional"`, `"extensional"` or `"all"`. After `load`, it stores what `p` lacks, and the next
  `reason()` derives the rest.

## Values

`str`, `bool`, `int`, `float` (double), `decimal.Decimal`, `datetime.datetime`, `datetime.date`,
`datetime.time`, `datetime.timedelta` (dayTimeDuration), `tuple` and `dict` convert to Nemo values
and back. Other values use the classes `Iri`, `LanguageString`, `Float` (32-bit float), `Literal`
(other typed literals), `Labeled` (labeled structures) and `Null`. An IRI is not equal to a string
with the same text: `Iri("a") != "a"`. `str()` of these classes gives the value in Nemo syntax.

## Errors

The engine raises `NemoError`, or its subclass `DiagnosticsError` for errors in the program or its
data. Its `diagnostics` list each diagnostic with `code`, `severity`, `message`, `labels`, `notes`
and `hints`, and its message is the rendered diagnostics. `Program.parse` does not raise: it
reports problems in `program.diagnostics`. A value that cannot be converted raises `ValueError` or
`TypeError`, and a bug in Nemo raises pyo3's `PanicException`.
