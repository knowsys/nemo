"""Type stubs for the `nmo` module, the Python bindings for Nemo."""

from collections.abc import Iterable, Iterator, Sequence
from typing import Any, final

__version__: str

# Values that cross the boundary: Python builtins where the mapping is
# lossless, small wrapper classes everywhere else. Python equality
# mirrors term identity: `Iri("a") != "a"`.
Value = Any

class NemoError(Exception):
    """The base of every error the engine raises."""

class DiagnosticsError(NemoError):
    """A failure with structured diagnostics: `diagnostics` holds them."""

    diagnostics: list[Diagnostic]

@final
class Label:
    """A label of a diagnostic: its message, and the place it points at if that is known."""

    message: str
    source: str | None
    line: int | None
    column: int | None

@final
class Diagnostic:
    """A diagnostic as plain data.

    Its string form is its full rendering, as a terminal shows it.
    """

    code: str
    severity: str
    message: str
    labels: list[Label]
    notes: list[str]
    hints: list[str]
    rendered: str

@final
class Iri:
    """An IRI, which is a term different from the string with the same characters."""

    value: str
    def __init__(self, value: str) -> None:
        """Creates an IRI from its text."""
        ...

@final
class LanguageString:
    """A language-tagged string like `"hallo"@de`."""

    text: str
    language: str
    def __init__(self, text: str, language: str) -> None:
        """Creates a language-tagged string.

        Raises `ValueError` if `language` is not a valid language tag.
        """
        ...

@final
class Float:
    """A 32-bit floating-point number.

    It is a term different from the 64-bit double with the same value,
    which is converted to a plain Python `float`.
    """

    value: float
    def __init__(self, value: float) -> None:
        """Creates a 32-bit float, rounding `value` to 32 bits."""
        ...

@final
class Null:
    """A labeled null, an anonymous value that the engine created.

    It can be read from the engine but not passed to it, since no term denotes it.
    Passing one to the engine raises `ValueError`.
    """

    id: int
    def __init__(self, id: int) -> None:
        """Creates a null with the number `id`, which is meaningful only within one engine."""
        ...

@final
class Literal:
    """A typed literal whose value no Python type holds, given by its lexical form and its
    datatype IRI.
    """

    lexical: str
    datatype: str
    def __init__(self, lexical: str, datatype: str) -> None:
        """Creates a typed literal.

        Passing it to the engine raises `ValueError` if `lexical` is not a valid lexical form
        of `datatype`.
        """
        ...

@final
class Labeled:
    """A labeled structure: a label, and the `tuple` or `dict` that it labels.

    For example, `point(1, 2)` is the label `point` with a tuple,
    and `config{port: 80}` is the label `config` with a dict.
    """

    label: str
    value: Any
    def __init__(self, label: str, value: Any) -> None:
        """Creates a labeled structure of `label` and `value`.

        Passing it to the engine raises `TypeError` if `value` is not a `tuple`, a `list`
        or a `dict`.
        """
        ...

@final
class Program:
    """A parsed program, with its text and the diagnostics of parsing.

    Parsing never fails: a statement that does not parse becomes a diagnostic,
    and the other statements form the program.
    Inspecting a program needs no engine and reads no data.
    """

    @staticmethod
    def parse(text: str, name: str = "<program>") -> Program:
        """Parses program text, which diagnostics refer to as `name`.

        It never raises: `diagnostics` lists what did not parse,
        and `ok` says whether parsing found no errors.
        """
        ...
    @staticmethod
    def parse_file(path: str) -> Program:
        """Parses a program file, named after its path, as `parse` does.

        Raises `OSError` if the file cannot be read.
        """
        ...
    @property
    def diagnostics(self) -> list[Diagnostic]:
        """Returns the diagnostics of parsing, both errors and warnings."""
        ...
    @property
    def ok(self) -> bool:
        """Returns whether the whole text parsed without errors."""
        ...
    @property
    def predicates(self) -> list[tuple[str, int]]:
        """Returns the predicates that the program's atoms name, each with its number of
        arguments, sorted.

        A predicate written with two numbers of arguments is listed twice.
        """
        ...
    def __len__(self) -> int:
        """Returns the number of statements that parsed."""
        ...

@final
class Cursor(Iterator[tuple[Value, ...]]):
    """An iterator over a predicate's rows, which holds only a bounded number of rows at a time."""

    @property
    def remaining(self) -> int:
        """Returns the number of rows not yet returned.

        Raises `NemoError` while another thread uses the cursor.
        """
        ...
    def __iter__(self) -> Cursor:
        """Returns the cursor itself."""
        ...
    def __next__(self) -> tuple[Value, ...]:
        """Returns the next row as a tuple of converted values.

        Raises `NemoError` while another thread uses the cursor or the engine,
        and `DiagnosticsError` if the rows cannot be read.
        """
        ...

# `ArrowStream`, and `Engine.arrow_stream`, `Engine.to_arrow` and `Engine.to_pandas`,
# exist only in a build with the `arrow` feature, which is on by default.
@final
class ArrowStream:
    """The rows of a predicate as Arrow record batches,
    which other libraries read through the Arrow C stream interface.
    """

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Returns the Arrow C stream capsule.

        Each call returns a new stream over the same batches.
        `requested_schema` is ignored.
        """
        ...
    def __len__(self) -> int:
        """Returns the number of rows across all batches."""
        ...

@final
class Engine:
    """The reasoning engine for one program, which holds the program, reasons, and returns the
    results.

    `reason()` reads the program's imports and applies the rules until they derive no new facts,
    the *fixpoint*.
    One method runs at a time, except `cancel`.
    A method called from another Python thread while one runs raises `NemoError` instead of
    waiting.

    The settings that a program depends on can be changed before `set_program` or after it:
    `set_parameter`, `unset_parameter`, `set_module`, `set_module_root`,
    `keep_import_columns` and `keep_predicates`.
    A change after it takes effect for the engine's program at once,
    which keeps what the change does not affect, as `set_program` keeps it.
    If the program no longer passes with the new setting,
    the method raises `DiagnosticsError`, and the setting stays as it was.
    """

    def __init__(self) -> None:
        """Creates an empty engine.

        Every `NOW()` in the engine's programs returns the instant at which the engine was created.
        """
        ...
    def add_rows(self, predicate: str, rows: Iterable[Iterable[Value]]) -> None:
        """Adds rows from memory to a predicate that the program declares with `@input`.

        `rows` is an iterable of rows, each an iterable of Python values,
        which are converted to Nemo values.
        Rows given before `set_program` become input facts with the program's facts,
        and `set_program` checks them as it checks those.
        Rows given after it are new facts, and the next `reason()` continues to the new fixpoint.
        Raises `ValueError` or `TypeError` for a value that does not convert,
        and `DiagnosticsError` for a row that the predicate does not accept,
        or with code N6202 for a predicate without `@input`.
        """
        ...
    def discard_added_rows(self, predicate: str) -> bool:
        """Drops the rows given through `add_rows` to a predicate,
        and returns whether there were any.

        Before `set_program`, these are the rows that wait for it:
        a failed `set_program` keeps them, and this drops the ones that need correcting.
        With a program, they are dropped from the predicate's facts,
        and the program's own facts and imports keep their rows.
        The next `reason()` drops the facts derived from the dropped rows,
        and derives again what still follows.
        Raises `DiagnosticsError` with code N6304 while reasoning is suspended.
        """
        ...
    def set_resource(self, name: str, content: str | bytes) -> None:
        """Provides a resource in memory under `name`.

        An `@import` of a resource with that name reads `content`, a `str` or `bytes`,
        instead of the file system.
        The imports of the resource that `reason()` read are read again by the next `reason()`,
        unless `content` is what the resource holds already.
        Raises `TypeError` if `content` is neither,
        and `DiagnosticsError` with code N6304 while reasoning is suspended.
        """
        ...
    def set_module(self, name: str, text: str) -> None:
        """Provides the text of a module under `name`, the name with which a `@use` refers to it,
        such as `lib::tc`.

        A `@use` of the module then reads this text instead of its file.
        If the engine has a program, the text takes effect for it at once (see `Engine`).
        Raises `DiagnosticsError` if `name` is not a module name,
        or if the engine's program has a problem with the text.
        """
        ...
    def set_module_root(self, name: str, directory: str) -> None:
        """Declares a module root, a directory whose modules a `@use` refers to as `name::module`.

        If the engine has a program, the root takes effect for it at once (see `Engine`).
        Raises `DiagnosticsError` if `name` is not a single plain name, or is `super`,
        or if the engine's program has a problem with the root.
        """
        ...
    def set_parameter(self, name: str, value: Value) -> None:
        """Sets the value of a parameter, which a program declares with `@parameter`.

        The parameter has this value in the engine's program (see `Engine`),
        and in every program given to `set_program`, `extend_program` and `check_program`,
        whatever value its declaration states.
        `name` is the name of the parameter, with or without its `$`,
        and `value` is a Python value, which is converted to a Nemo value.
        While a value is set for a parameter that a program does not declare,
        setting the program raises `DiagnosticsError` with code N6006,
        until `unset_parameter` removes the value.
        Raises `ValueError` or `TypeError` for a value that does not convert,
        and `ValueError` for a null.
        Raises `DiagnosticsError` if the engine's program has a problem with the value,
        with code N6006 if it does not declare the parameter.
        """
        ...
    def unset_parameter(self, name: str) -> bool:
        """Removes the value that `set_parameter` set for a parameter,
        and returns whether one was set.

        The parameter then has the value that its declaration states,
        in the engine's program and in the programs given afterwards.
        Raises `DiagnosticsError` if the engine's program has a problem without the value,
        such as a declaration that states none.
        """
        ...
    def set_import_directory(self, directory: str) -> None:
        """Sets the directory against which relative import resources are resolved.

        Without it, they are resolved against the directory of the program file that contains
        the import, or the working directory for a program parsed from text.
        The imports that `reason()` read through a relative path are read again by the next
        `reason()`, apart from those that a resource provided through `set_resource` serves.
        Raises `DiagnosticsError` with code N6304 while reasoning is suspended.
        """
        ...
    def keep_import_columns(self) -> None:
        """Makes imports keep every column, including those that no rule reads,
        so that a trace names imported facts by all their columns.

        The rows that no rule can use are left out either way,
        so an import may still not be kept in full (see `keep_predicates`).
        `keep_predicates` keeps every column and row of an import.
        If the engine has a program, the change takes effect for it at once (see `Engine`),
        and the next `reason()` reads the imports that left out columns again.
        """
        ...
    def keep_predicates(self, predicates: str | Iterable[str]) -> None:
        """Keeps every fact of the given predicates.

        A predicate is *kept in full* if every one of its facts is stored.
        Outputs are kept in full, and so is every predicate that this selects.
        The outputs are the predicates that the program declares `@output` or exports,
        or, if it declares neither, those that its rules and facts define.
        `rows`, `cursor`, `row_count`, tracing and exports need a predicate that is kept in full.
        `predicates` is an iterable of predicate names, or a role: `"intensional"` selects every
        predicate that rules or facts define, `"extensional"` every one that gets its facts
        from imports or `add_rows`, and `"all"` both. A predicate with the role `"both"` is
        selected by either.
        A selected import keeps every column and row.

        Each call adds to the predicates, for the engine's program and every program set
        afterwards.
        If the engine has a program, the selection takes effect for it at once (see `Engine`):
        the selected predicates gain the facts that the program left out,
        and the next `reason()` reads the imports that were left out and derives the rest.
        Raises `ValueError` for a string that is not a role,
        and `DiagnosticsError` with code N6304 while reasoning is suspended.
        A call that raises selects nothing.
        """
        ...
    def set_program(self, program: Program) -> None:
        """Sets the engine's program: its facts become input facts,
        and its imports and rules are ready for `reason()`, which reads the imports.

        Relative resources are resolved against the directory of the program's file
        (see `set_import_directory`).

        If the engine has a program, `program` replaces it,
        and the engine keeps what the change does not affect.
        A fact or an import that both programs have is not read again,
        and a rule that both have keeps the facts that it derived.
        A predicate that loses a fact, an import or its `@input`, or whose `@declare`
        changes, is read anew, and the rows added to it through `add_rows` are checked against
        the new program, which raises `DiagnosticsError` if it refuses one.
        The next `reason()` drops the derived facts that no longer hold,
        and continues to the fixpoint of the new program.
        Until then, reads still return them.
        A changed `@prefix`, `@base`, `@parameter` or `@type` can change the meaning of any
        name or value, so every predicate is then read anew and every derived fact dropped.
        Raises `DiagnosticsError` if the program does not parse or has a problem,
        and with code N6304 while reasoning is suspended.
        """
        ...
    def extend_program(self, program: Program) -> None:
        """Extends the engine's program with the statements of `program`.

        The new facts are stored,
        and the next `reason()` reads the new imports and continues to the new fixpoint.
        An extension cannot change what the program's statements mean,
        so a new `@base`, a prefix bound to another IRI, or a parameter declared again
        raises `DiagnosticsError`, since these need `set_program`.
        """
        ...
    def discard_derived_facts(self) -> None:
        """Drops every fact that reasoning derived,
        so that the next `reason()` derives them all again from the input facts.

        The program and its input facts stay, so no import that a run read is read again.
        An import with a `where` clause fetches its data again,
        and the reports about its earlier fetches are dropped.
        Raises `DiagnosticsError` if the engine has no program,
        and with code N6304 while reasoning is suspended.
        """
        ...
    def check_program(self, program: Program) -> list[Diagnostic]:
        """Checks a program without setting it, and returns its diagnostics.

        No data is read and nothing is stored.
        The rows given through `add_rows` are checked as `set_program` checks them.
        Each `@module` block that no `@use` reaches is checked too, as a program of its own,
        and so is each block that the program uses if the program does not link.
        Every problem, warnings included, is returned rather than raised.
        """
        ...
    def reason(self) -> None:
        """Reads the imports that no earlier call has read, and reasons to the fixpoint:
        it applies the rules until they derive no new facts.

        Remote imports are fetched.
        A request is retried up to five times if the server asks to wait (status 429 or 503)
        or is overloaded (status 502 or 504).
        The GIL is released while it runs.
        Ctrl-C cancels it between imports, between rule applications, or while it waits for data
        from the network, and raises `KeyboardInterrupt`; `reason()` continues where it stopped.
        Raises `DiagnosticsError` if the engine has no program, if an import cannot be read,
        or if a rule application fails.
        An import that cannot be read stops the call before any rule is applied,
        and the next `reason()` reads the imports that this one did not read in full.
        """
        ...
    def cancel(self) -> None:
        """Cancels the method that is running in another thread.

        Reasoning stops between rule applications,
        and a method that waits for data from the network stops waiting.
        The cancelled method then raises `DiagnosticsError`.
        In the thread that runs the method, Ctrl-C cancels it instead.
        A cancellation before a method starts has no effect.
        """
        ...
    def cancel_suspended(self) -> bool:
        """Discards reasoning that is suspended for data from the network,
        and returns whether there was any.

        Reasoning that is cancelled while it waits for data from the network is *suspended*:
        `reason()` continues it, and until then the methods that change the program or its
        facts, such as `set_program` and `add_rows`, raise `DiagnosticsError` with code N6304.
        Discarding it stops it as a cancellation between rule applications does,
        and the next `reason()` continues toward the fixpoint.
        """
        ...
    def trace(self, facts: str | Sequence[str]) -> dict[str, Any]:
        """Traces facts, and returns the trace response as a dict.

        `facts` is one fact as a string, such as `"reach(a, b)"`, or a list of such strings,
        and the terminating `.` may be left out.
        The response lists, for each fact, its node if the fact holds,
        and the nodes of the derivations.
        A node's `rule` is the dict of its rule, and its `premises` are the nodes of its
        premises, so a derivation can be walked like a tree,
        and a fact that several derivations use is one dict.
        Raises `DiagnosticsError` for a text that is not a fact, or if the facts cannot be
        traced, for example while the engine holds updates that `reason()` has not processed.
        """
        ...
    def trace_ascii(self, facts: str | Sequence[str]) -> str:
        """Traces facts as `trace` does, and returns the response as ASCII proof trees."""
        ...
    def tree_for_table(self, query: dict[str, Any]) -> dict[str, Any]:
        """Answers a `treeForTable` query, as the explanation view of the Nemo web application
        sends it, given as a dict.

        The response, also a dict, contains the facts that the query selects,
        with their derivations expanded.
        The query and the response use the web application's camelCase keys.
        Raises `NemoError` for a query that does not have the shape the web application sends,
        and `DiagnosticsError` if the engine cannot answer it.
        """
        ...
    def table_entries_for_tree_nodes(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        """Answers a `tableEntriesForTreeNodes` query, as the explanation view of the Nemo web
        application sends it, given as a dict.

        The response is a list of dicts, one for each node of the tree that the query
        describes, with the node's facts, parents before children.
        The query and the response use the web application's camelCase keys.
        Raises as `tree_for_table` does.
        """
        ...
    def written_rule(self, id: int) -> dict[str, Any] | None:
        """Returns the rule with the number `id`, by which traces and queries refer to it,
        or `None` if no rule has that number.

        The number is the position of the rule's statement in the written program, counted
        from 0.
        A rule is a rule statement or an import with a `where` clause.
        The rule is a dict with `rule`, its number, `text`, its text as written,
        `name`, its `#[name]`, if it has one, `source`, where it is written, if that is known,
        and `instances`, the `@use` directives through which its module is used, outermost
        first, for a rule of a module.
        A `source` is a dict with `file`, `start`, `end`, `line` and `column`,
        and an instance a dict with `text` and `source`.
        """
        ...
    def rows(self, predicate: str) -> list[tuple[Value, ...]]:
        """Returns the rows of a predicate, as a list of tuples of converted values.

        For large results, iterate over `cursor` instead.
        Raises `DiagnosticsError` for a predicate that the program does not have,
        or that is not kept in full (see `keep_predicates`),
        and `ValueError` for a map whose keys convert to the same dict key.
        """
        ...
    def cursor(self, predicate: str) -> Cursor:
        """Returns an iterator over a predicate's rows, which holds only a bounded number of rows
        at a time, however large the predicate is.

        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def row_count(self, predicate: str) -> int:
        """Returns the number of rows of a predicate.

        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def predicates(self) -> list[tuple[str, int, str]]:
        """Returns every predicate of the program, sorted by name,
        as a tuple of its name, its number of arguments and its role.

        The role is `"intensional"` for a predicate that only rules and facts define,
        `"both"` for one that rules or facts define and that can also get facts from imports
        or an `@input`, and `"extensional"` for any other.
        """
        ...
    def column_types(self, predicate: str) -> list[str] | None:
        """Returns the inferred types of a predicate's arguments, each written as in a type
        declaration, such as `int`.

        Returns `None` for a predicate that the program never used,
        or that is not kept in full (see `keep_predicates`).
        """
        ...
    def export(self, directory: str) -> None:
        """Writes the program's exports into `directory`.

        Raises `DiagnosticsError` if the engine has no program, or if a file cannot be written.
        """
        ...
    # The three Arrow methods exist only with the `arrow` feature (see `ArrowStream`).
    def arrow_stream(self, predicate: str) -> ArrowStream:
        """Returns a predicate's rows as an Arrow stream.

        The stream implements the Arrow C stream interface (`__arrow_c_stream__`),
        so libraries that accept it read it directly,
        as in `polars.DataFrame(stream)` or `pyarrow.table(stream)`.
        It needs no pyarrow.
        A column whose values are all integers, all doubles or all booleans becomes an Arrow
        array of that type, and every other column becomes text.
        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def to_arrow(self, predicate: str) -> Any:
        """Returns a predicate's rows as a `pyarrow.Table`, which needs pyarrow."""
        ...
    def to_pandas(self, predicate: str) -> Any:
        """Returns a predicate's rows as a `pandas.DataFrame`, which needs pyarrow and pandas."""
        ...
    def reports(self) -> list[Diagnostic]:
        """Returns the reports, such as warnings, that the engine has collected about its program
        and its runs.
        """
        ...
    @property
    def input_fact_count(self) -> int:
        """Returns the number of input facts: the program's facts, the rows of its imports,
        and the rows given through `add_rows`.
        """
        ...
    @property
    def derived_fact_count(self) -> int:
        """Returns the number of facts that reasoning added: the derived facts,
        and the facts that imports fetched during reasoning.
        """
        ...
    @property
    def rule_application_count(self) -> int:
        """Returns the number of rule applications performed so far."""
        ...
    @property
    def memory_bytes(self) -> int:
        """Returns the number of bytes of memory that the engine's facts currently use."""
        ...
    def timings(self) -> dict[str, int]:
        """Returns the wall-clock time that reasoning spent in each of its phases, in nanoseconds.

        The keys are `read`, the time of reading the imports, `apply`, the time of applying the
        rules, `store`, the time of adding the derived facts to their predicates, and
        `consolidate`, the time of merging a predicate's facts between rounds of rule
        applications.
        """
        ...
