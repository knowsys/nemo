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
engine.add_rows("parent", [(nmo.Iri("carol"), nmo.Iri("dave"))])
engine.set_program(program)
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

- Input: `add_rows` gives rows to a predicate declared with `@input`,
  `register_resource` provides the bytes of an `@import` resource and `unregister_resource`
  takes them back, `set_parameter` sets a `@parameter`,
  and `register_module` and `register_module_root` provide the modules of `@use`.
  Each of them can be called before or after `set_program`.
  Providing a module leaves the engine's program as it is, so a module and the program that
  uses it change together: provide the module, then set the program.
  `forbid_file_access` makes the engine read only what it is given, and no file.
- Running: `set_program`, `program`, `check_program` and `reason`. A `Program` is a sequence of
  statements, so `engine.set_program(engine.program() + more)` adds statements. `reason` reads the
  imports and applies the rules, and releases the GIL. Ctrl-C, or `cancel()` from another thread,
  stops it, and `reason()` continues where it stopped.
  `discard_derived_facts` drops the derived facts, so that `reason()` derives them again.
- Results: `rows`, `cursor` (in bounded memory, with `skip` to read any range of the rows),
  `row_count`, `predicates`, and `export(directory)` for the program's exports.
  `term_parts` returns a value as the parts of its Nemo syntax, with each IRI abbreviated by
  the program's `@prefix` and `@base` declarations, for showing it. `arrow_stream` returns a predicate as an Arrow
  stream and `to_arrow` as a `pyarrow.Table`, both with the exact values, and `to_pandas` as a
  `pandas.DataFrame`, in which columns of booleans, 64-bit integers, floats, doubles, strings or
  IRIs, and most columns of dateTimes, have pandas types, and other columns hold the values that
  `rows` returns.
- Tracing: `trace`, `trace_ascii`, `tree_for_table` and `table_entries_for_tree_nodes`.

A relative `@import` resource is resolved against the directory of the program file
(`Program.parse_file`), or the working directory for a parsed text. `set_import_directory`
changes this.

Remote imports (HTTP and SPARQL) are fetched by `reason`. It sends up to five requests at once,
and retries a request up to five times if the server asks to wait (status 429 or 503) or is
overloaded (status 502 or 504).
Reasoning cancelled while it waits for the network is suspended: `reason()` continues it, and
`cancel_suspended()` stops it, after which the next `reason()` continues.

The engine skips the rules, facts and imports that no output needs. The outputs are the `@output` and
exported predicates, or, if the program declares none, every predicate that rules or facts
define. An `@input` predicate is kept too. An import keeps only the columns and rows that the rules
can use, and a SPARQL import that only rules read may not be stored at all. Reading a predicate that
is not kept in full raises an error. To keep more:

- `keep_import_columns()` to keep every column of the imports;
- `keep_predicates(["p"])` to keep every fact of `p`, as for an `@output`. It also accepts a
  role: `"intensional"`, `"extensional"` or `"all"`. After `set_program`, `p` gains the facts that
  the program left out, and the next `reason()` reads the imports that were left out and derives
  the rest.

## Values

`str`, `bool`, `int`, `float` (double), `decimal.Decimal`, `datetime.datetime`, `datetime.date`,
`datetime.time`, `datetime.timedelta` (dayTimeDuration), `tuple` and `dict` convert to Nemo values
and back. Other values use the classes `Iri`, `LanguageString`, `Float` (32-bit float), `Literal`
(other typed literals), `Labeled` (labeled structures) and `Null`. An IRI is not equal to a string
with the same text: `Iri("a") != "a"`. `str()` of these classes gives the value in Nemo syntax.

## Errors

The engine raises `NemoError`, or its subclass `DiagnosticsError` for errors in the program or its
data. Its `diagnostics` list each diagnostic with `code`, `severity`, `message`, `fields` (the
named values of the message, such as the `resource` that a problem is about), `labels`, `notes`
and `hints`, and its message is the rendered diagnostics. `Program.parse` does not raise: it
reports problems in `program.diagnostics`. A value that cannot be converted raises `ValueError` or
`TypeError`, and a bug in Nemo raises pyo3's `PanicException`.
