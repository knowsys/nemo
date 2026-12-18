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
    """A label of a diagnostic: its message, and the place it points at if that is known.

    A label with an empty message only marks its place.
    """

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
    fields: dict[str, str]
    labels: list[Label]
    notes: list[str]
    hints: list[str]
    rendered: str

@final
class TermPart:
    """A part of a value written in Nemo syntax.

    The texts of the parts of a value, one after the other, are the value in Nemo syntax.
    A part of an element of a tuple or a map belongs to the element: in `stop("Hbf", 1)`,
    `stop` is the label of a tuple, and `"Hbf"` is the content of a string.

    `role` says what the part is in the value that it belongs to: its `"content"`,
    a `"language"` tag, a `"datatype"`, the `"label"` of a tuple or a map, or `"punctuation"`.
    `type` is the type of that value, as `argument_types` writes the type of a column that holds
    only such values, such as `"int"`, `"string"` or `"date"`.
    `text` is the part as it is written, and `iri` the IRI that it names, if it is the content
    of an IRI, a label or a datatype.
    """

    role: str
    type: str
    text: str
    iri: str | None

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
    """A null: a value that an existential rule invented, or a blank node read from RDF.

    It can be read from the engine but not passed to it,
    since a null cannot be written as a term.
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
class Statement:
    """One statement of a program: a fact, a rule, a directive or a `@module` block.

    `str()` gives the statement in Nemo syntax.
    """

    def __str__(self) -> str:
        """Returns the statement in Nemo syntax, printed from the parsed statement rather
        than copied from the original text.
        """
        ...

@final
class Program:
    """A program: a sequence of statements, with the diagnostics of parsing them.

    Parsing never fails: a statement that does not parse becomes a diagnostic,
    and the other statements form the program.
    A program is a sequence of its statements: it has a length, an index and an iterator,
    `a + b` is the program of the statements of `a` followed by those of `b`,
    and `Program(statements)` is the program of the given statements.
    So a program is changed by making another from its statements,
    which `Engine.set_program` then takes.
    Each statement keeps the text that it was parsed from, which diagnostics point into.
    Inspecting a program needs no engine and reads no data.
    """

    def __init__(self, statements: Iterable[Statement]) -> None:
        """Makes the program of the given statements, in their order.

        Its diagnostics are those of the texts that the statements were parsed from.
        """
        ...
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
        """Returns the diagnostics of parsing the program's texts, both errors and warnings."""
        ...
    @property
    def ok(self) -> bool:
        """Returns whether the program's texts parsed without errors."""
        ...
    @property
    def predicates(self) -> list[tuple[str, int]]:
        """Returns the predicates that the program's atoms name, each with its number of
        arguments, sorted.

        A predicate written with two numbers of arguments is listed twice.
        """
        ...
    def __len__(self) -> int:
        """Returns the number of statements."""
        ...
    def __getitem__(self, index: int) -> Statement:
        """Returns the statement at `index`, counted from the end if it is negative.

        Raises `IndexError` if the program has no such statement.
        """
        ...
    def __iter__(self) -> Iterator[Statement]:
        """Returns an iterator over the statements, in order."""
        ...
    def __add__(self, other: Program) -> Program:
        """Returns the program of this program's statements followed by those of `other`."""
        ...
    def __str__(self) -> str:
        """Returns the program in Nemo syntax, printed from the parsed statements rather
        than copied from the original texts.
        """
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
    def skip(self, rows: int) -> None:
        """Moves the cursor past the next `rows` rows without reading them,
        or past all that are left if they are fewer.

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

    The columns are named `column0`, `column1` and so on, and hold the exact values.
    A column whose values are all of one kind has the Arrow type of that kind:

    - booleans are `bool`, floats `float32`, doubles `float64` and strings `string`,
    - integers are `int64`, and integers and decimals are `decimal128` if one of them is a
      decimal or beyond 64 bits,
    - dates are `date32`, times `time64[us]` and dateTimes `timestamp[us]`,
      with the offset of the dateTimes as the time zone,
    - tuples are lists or structs, and maps are Arrow maps or structs.

    A kind that Arrow lacks is marked by an Arrow extension name on the column's field,
    and a library that does not know the name reads the column by its Arrow type:

    - IRIs are `string` marked `nemo.iri`,
    - nulls are `string` marked `nemo.null`, each written as `_:` and its label,
    - durations are `string` marked `nemo.duration`,
    - language strings are a struct of `value` and `language` marked `nemo.langstring`,
    - literals of other datatypes are a struct of `lexical` and `datatype` marked `nemo.literal`,
    - tuples are marked `nemo.tuple` if they are a struct or have a label,
      and maps are marked `nemo.map` if they have a label.

    Dates, times and dateTimes are `string` marked `nemo.date`, `nemo.time` or `nemo.datetime`
    if one of them does not fit these types: a date or a dateTime outside the years 1 to 9999,
    a time or a dateTime finer than a microsecond, a date or a time with an offset,
    or dateTimes that differ in their offsets.
    A column with values of several kinds is a struct marked `nemo.any` with one field per kind,
    such as `iri`, `string` and `int`, of which one is set in each row.
    A value that the Arrow type of its kind does not hold, such as an integer of more than 38
    digits or a tuple among tuples with other labels, is `string` in Nemo syntax marked
    `nemo.term`.
    A column of a predicate without rows has the type `null`.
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
    """The reasoning engine, which computes the facts that follow from a program.

    `set_program` gives the engine a program.
    `reason()` reads the program's imports and applies its rules until no new fact follows,
    which is the *fixpoint*.
    `rows` and the other result methods return the facts.

    The engine computes only what the program's outputs need.
    The outputs are the predicates that the program declares `@output` or exports,
    or all predicates that have rules or facts if it declares none.
    An output is *kept in full*: the engine has every one of its facts.
    `rows` and tracing raise `DiagnosticsError` for a predicate that is not kept in full,
    and `keep_predicates` selects more predicates to keep in full.

    The program, its facts and the settings can change at any time, also after reasoning.
    After a change, the results are out of date until the next `reason()`,
    which computes only what the change requires.
    A method that raises leaves the engine as it was.
    While reasoning is suspended (see `cancel_suspended`), the methods that make a change
    raise `DiagnosticsError` with code N6304.

    A program reads the modules that its `@use` directives name when it is set.
    Until it is set again, the engine's program keeps the modules that it has read.
    A module file that changes on disk, a text that `register_resource` or `register_module`
    provides, a resource that `unregister_resource` removes,
    a root that `register_module_root` declares and `forbid_file_access`
    take effect when a program is set next.
    So a module and the program that uses it change together:
    provide the module, then set the program.

    One method runs at a time, except `cancel`.
    A method called from another Python thread while one runs raises `NemoError` instead of
    waiting.
    """

    def __init__(self) -> None:
        """Creates an empty engine.

        Every `NOW()` in the engine's programs returns the instant at which the engine was created.
        """
        ...
    def add_rows(self, predicate: str, rows: Iterable[Iterable[Value]]) -> None:
        """Adds facts to a predicate that the program declares with `@input`.

        `rows` is an iterable of rows, each an iterable of Python values,
        which are converted to Nemo values.
        Each row holds the values of one fact,
        and must fit the predicate as a fact written in the program would.
        Rows can be added before `set_program`, which then checks them.
        The rows stay when the program is replaced, until `discard_added_rows` removes them.
        Raises `ValueError` or `TypeError` for a value that does not convert,
        and `DiagnosticsError` for a row that does not fit the predicate,
        or with code N6202 for a predicate without `@input`.
        """
        ...
    def discard_added_rows(self, predicate: str) -> bool:
        """Removes the rows that `add_rows` added to a predicate,
        and returns whether there were any.

        The facts that the program states or imports for the predicate stay.
        """
        ...
    def register_resource(self, name: str, content: str | bytes) -> None:
        """Provides a resource in memory under `name`.

        The resource stands in for the file or the URL of that name:
        an `@import` that would read it reads `content`, a `str` or `bytes`.
        A name that is no URL is the path of the file, so `./data/p.csv` and `data/p.csv` name
        one resource, which an import of `p.csv` reads under the import directory `data`.
        A `@use` reads it as the module whose file has that name: `@use lib::tc` reads the
        resource `lib/tc.rls`, and an `@import` in that module reads a resource next to it.
        Providing a name again replaces its content, and changes nothing if the content is
        the same.
        The next `reason()` reads the imports of a resource with other content again.
        A program reads its modules when it is linked (see `Engine`),
        so the engine's program keeps the module text that it has.
        Raises `TypeError` if `content` is neither a `str` nor `bytes`.
        """
        ...
    def unregister_resource(self, name: str) -> bool:
        """Removes the resource that `register_resource` provided under `name`,
        and returns whether there was one.

        The name then stands for its file or its URL alone, as a name that was never provided
        does, and the next `reason()` reads the imports of the resource again, from there.
        A program reads its modules when it is linked (see `Engine`),
        so the engine's program keeps the module text that it has.
        """
        ...
    def register_module(self, name: str, text: str) -> None:
        """Provides the text of a module under `name`, the name with which a `@use` refers to it,
        such as `lib::tc`.

        A `@use` of the module then reads this text and not the module's file.
        Providing a name again replaces its text.
        A program reads its modules when it is linked (see `Engine`),
        so the engine's program keeps the module text that it has.
        Raises `DiagnosticsError` if `name` is not a module name.
        """
        ...
    def register_module_root(self, name: str, directory: str) -> None:
        """Declares a module root, a directory whose modules a `@use` refers to as `name::module`.

        Declaring a name again replaces its directory.
        A program reads its modules when it is linked (see `Engine`),
        so the engine's program keeps the modules that it has.
        Raises `DiagnosticsError` if `name` is not a single plain name, or is `super`.
        """
        ...
    def set_parameter(self, name: str, value: Value) -> None:
        """Sets the value of a parameter that the program declares with `@parameter`.

        The value replaces the one that the declaration states, in the engine's program and in
        every program that the engine is given later.
        `unset_parameter` removes it.
        `name` is the parameter's name, with or without its `$`,
        and `value` is a Python value, which is converted to a Nemo value.
        Raises `ValueError` or `TypeError` for a value that does not convert,
        and `ValueError` for a null.
        Raises `DiagnosticsError` if the engine's program has a problem with the value,
        with code N6006 if it does not declare the parameter.
        An engine without a program takes a value for any name,
        and a program that does not declare the parameter is then set with the warning N6007,
        which `reports` returns.
        """
        ...
    def unset_parameter(self, name: str) -> bool:
        """Removes the value that `set_parameter` set for a parameter,
        and returns whether one was set.

        The parameter then has the value that its declaration states.
        Raises `DiagnosticsError` if the engine's program has a problem without the value,
        such as a declaration that states none.
        """
        ...
    def set_import_directory(self, directory: str) -> None:
        """Sets the directory against which the relative resources of imports are resolved.

        Without it, they are resolved against the directory of the program file that contains
        the import, or the working directory for a program parsed from text.
        The next `reason()` reads the imports with a relative resource again,
        in the new directory.
        """
        ...
    def forbid_file_access(self) -> None:
        """Makes the engine read no files, and not standard input.

        An `@import` then reads only a resource that is remote or that `register_resource`
        provided, and `reason` raises `DiagnosticsError` with code N5513 for any other,
        which names the resource.
        A `@use` finds a module only among what `register_resource` and `register_module` provided.
        The engine's program keeps the modules that it has read,
        and the rows that its imports have read from files.
        This cannot be taken back.
        """
        ...
    def keep_import_columns(self) -> None:
        """Makes imports keep every column, also the columns that no rule reads.

        By default, an import leaves out the columns and the rows that no rule can use,
        which does not change what the rules derive.
        With every column kept, a trace shows an imported fact with all its arguments.
        The rows that no rule can use are still left out.
        `keep_predicates` keeps an import in full.
        """
        ...
    def keep_predicates(self, predicates: str | Iterable[str]) -> None:
        """Selects predicates to keep in full, as the program's outputs are (see `Engine`).

        A selected predicate can be read and traced even if no output needs it.
        `predicates` is an iterable of predicate names, or a role: `"intensional"` selects every
        predicate that rules or facts define, `"extensional"` every one that gets its facts
        from imports or `add_rows`, and `"all"` both.
        A predicate with the role `"both"` is selected by either.
        The selection adds to earlier ones, and holds for every program that the engine is given.
        Raises `ValueError` for a string that is not a role.
        """
        ...
    def set_program(self, program: Program) -> None:
        """Sets the engine's program, or replaces the one that it has.

        The next `reason()` computes the program's facts.
        If the program replaces another, the engine keeps what both programs share:
        an import that both have is not read again,
        and the next `reason()` computes only what the change requires.
        So statements are added to the engine's program, or removed from it,
        by setting a program made from the statements of `program()`.
        Raises `DiagnosticsError` if a text of the program does not parse,
        if the program or a module that it uses has a problem,
        or if a row added through `add_rows` does not fit the program.
        The GIL is released while it runs.
        """
        ...
    def program(self) -> Program | None:
        """Returns the engine's program as `set_program` was given it,
        or `None` for an engine without a program.
        """
        ...
    def discard_derived_facts(self) -> None:
        """Discards every derived fact, so that the next `reason()` derives them all again.

        No import is read again, but an import with a `where` clause fetches its data again.
        Raises `DiagnosticsError` if the engine has no program.
        """
        ...
    def check_program(self, program: Program) -> list[Diagnostic]:
        """Checks a program without setting it, and returns its diagnostics.

        The check finds every problem that `set_program` would raise,
        and returns them with the warnings.
        It reads no import and leaves the engine as it was.
        It uses the engine's settings and the rows added through `add_rows`,
        as `set_program` does.
        Every `@module` block of the program is checked, also one that no `@use` names.

        For a program that is not `ok`, a statement that did not parse may be what the
        program lacks.
        The check then does not report that something is missing that a statement could give,
        such as the declaration of a prefix or of a parameter,
        or the facts without which a rule can never fire.
        Nor does it report a problem with a `@use` of one of the program's `@module` blocks,
        or with a name that is read through such a `@use`,
        since the block may lack a statement too.
        """
        ...
    def reason(self) -> None:
        """Reads the program's imports and applies its rules until no new fact follows.

        A later call computes only what changed since.
        Each import is read once, so a later call does not notice a file that changed in between.
        Remote imports are fetched.
        A request is retried up to five times if the server asks to wait (status 429 or 503)
        or is overloaded (status 502 or 504).
        The GIL is released while it runs.
        Ctrl-C stops it and raises `KeyboardInterrupt`.
        A call that is stopped or raises keeps the work that it finished,
        and the next `reason()` continues from there.
        Raises `DiagnosticsError` if the engine has no program, if an import cannot be read,
        or if a rule application fails.
        """
        ...
    def cancel(self) -> None:
        """Stops a `reason()` that runs in another thread.

        The `reason()` finishes the import or the rule application that it is at,
        or stops waiting for the network, and raises `DiagnosticsError`.
        In the thread that runs `reason()`, Ctrl-C stops it instead.
        A call while no `reason()` runs has no effect.
        """
        ...
    def cancel_suspended(self) -> bool:
        """Ends the suspension, if reasoning is suspended, and returns whether it was.

        Reasoning is *suspended* if it is stopped while it waits for data from the network.
        The next `reason()` continues it.
        Until then, the methods that change the program, its facts or a setting raise
        `DiagnosticsError` with code N6304.
        After this call they work again,
        and the next `reason()` continues from the facts that the engine has.
        """
        ...
    def trace(self, facts: str | Sequence[str]) -> dict[str, Any]:
        """Traces facts, and returns the trace response as a dict.

        `facts` is one fact as a string, such as `"reach(a, b)"`, or a list of such strings,
        and the terminating `.` may be left out.
        A predicate of a module is named as the program names it, as in
        `"closure::reach(1, 2)"`.
        The response lists, for each fact, its node if the fact holds,
        and the nodes of the derivations.
        A node's `rule` is the dict of its rule, and its `premises` are the nodes of its
        premises, so a derivation can be walked like a tree,
        and a fact that several derivations use is one dict.
        Raises `DiagnosticsError` for a text that is not a fact, or if the facts cannot be
        traced, for example after a change that `reason()` has not computed yet.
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
        Like `trace`, the query reads only the facts that `reason` stored:
        it reads no file and sends no request.
        The query and the response use the web application's camelCase keys.
        Raises `NemoError` for a query that does not have the shape the web application sends,
        and `DiagnosticsError` if the engine cannot answer it.
        """
        ...
    def table_entries_for_tree_nodes(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        """Answers a `tableEntriesForTreeNodes` query, as the explanation view of the Nemo web
        application sends it, given as a dict.

        The response is a list of dicts, one for each node of the tree that the query
        describes, parents before children.
        A node has the facts whose derivations fit the tree.
        The query and the response use the web application's camelCase keys.
        Raises as `tree_for_table` does.
        """
        ...
    def written_rule(self, id: int) -> dict[str, Any] | None:
        """Returns the rule with the number `id`, by which traces and queries refer to it,
        or `None` if no rule has that number.

        The number is the position of the rule's statement in the program, counted from 0.
        A rule is a rule statement or an import with a `where` clause.
        The rule is a dict with `rule`, its number, `text`, its text,
        `name`, its `#[name]`, if it has one, `source`, where it is written, if that is known,
        and `instances`, the `@use` directives through which its module is used, outermost
        first, for a rule of a module.
        In the text, a predicate of a module is written as in a trace's facts,
        as in `closure::reach`.
        A `source` is a dict with `file`, `start`, `end`, `line` and `column`,
        and an instance a dict with `text` and `source`.
        """
        ...
    def rows(self, predicate: str) -> list[tuple[Value, ...]]:
        """Returns the rows of a predicate, as a list of tuples of converted values.

        For large results, iterate over `cursor` instead.
        A predicate whose number of arguments is not known, such as an `@output` that no other
        statement names, has no rows.
        Raises `DiagnosticsError` for a predicate that the program does not have,
        or that is not kept in full (see `Engine`),
        and `ValueError` for a map whose keys convert to the same dict key.
        """
        ...
    def cursor(self, predicate: str) -> Cursor:
        """Returns an iterator over a predicate's rows, which holds only a bounded number of rows
        at a time, however large the predicate is.

        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def term_parts(self, value: Value) -> list[TermPart]:
        """Returns the parts of a value written in Nemo syntax, in order,
        with each IRI abbreviated by the program's `@prefix` and `@base` declarations.

        The texts of the parts, one after the other, are a term that the program reads back as
        the value, unless the value contains a null.
        `value` is converted as a value of `add_rows` is.
        Raises `TypeError` or `ValueError` for a value that does not convert.
        """
        ...
    def row_count(self, predicate: str) -> int:
        """Returns the number of rows of a predicate.

        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def predicates(self) -> list[tuple[str, int, str]]:
        """Returns the program's predicates, sorted by name,
        each as a tuple of its name, its number of arguments and its role.

        The name has the program's `@base` and `@prefix` declarations applied,
        and the methods that take a predicate expect it in this form.
        The role is `"intensional"` for a predicate that only rules and facts define,
        `"both"` for one that rules or facts define and that can also get facts from imports
        or an `@input`, and `"extensional"` for any other.
        A predicate is listed once its number of arguments is known.
        An output that no other statement names has none,
        and an imported predicate whose number of arguments only its data shows has one once
        `reason()` has read a row of it.
        """
        ...
    def argument_types(self, predicate: str) -> list[str] | None:
        """Returns the inferred types of a predicate's arguments, each written as in a type
        declaration, such as `int`.

        Returns `None` for a predicate that the program never used,
        for one whose number of arguments is not known,
        and for one that is not kept in full (see `keep_predicates`).
        """
        ...
    def export(self, directory: str) -> None:
        """Writes the program's exports into `directory`.

        Raises `DiagnosticsError` if the engine has no program, or if a file cannot be written.
        """
        ...
    # The three Arrow methods exist only with the `arrow` feature (see `ArrowStream`).
    def arrow_stream(self, predicate: str) -> ArrowStream:
        """Returns a predicate's rows as an Arrow stream,
        with the columns that `ArrowStream` describes.

        The stream implements the Arrow C stream interface (`__arrow_c_stream__`),
        so libraries that accept it read it directly,
        as in `polars.DataFrame(stream)` or `pyarrow.table(stream)`.
        It needs no pyarrow.
        Raises `DiagnosticsError` as `rows` does.
        """
        ...
    def to_arrow(self, predicate: str) -> Any:
        """Returns a predicate's rows as a `pyarrow.Table`
        with the columns that `ArrowStream` describes, which needs pyarrow.
        """
        ...
    def to_pandas(self, predicate: str) -> Any:
        """Returns a predicate's rows as a `pandas.DataFrame`, which needs pyarrow and pandas.

        The columns are named `column0`, `column1` and so on.
        A column whose values are all booleans, all integers of 64 bits, all floats or all
        doubles has the pandas type `bool`, `int64`, `float32` or `float64`.
        A column whose values are all strings or all IRIs has the type that pandas gives strings,
        and holds each IRI as its text.
        A column whose values are all dateTimes of whole microseconds in the years 1 to 9999,
        either all without an offset or all with the same offset,
        has the type `datetime64[us]`, with the offset as its time zone.
        Every other column, such as one of dates or one with values of several kinds,
        is an `object` column of the values that `rows` returns.
        For columns that keep the Arrow types of `to_arrow`, use
        `engine.to_arrow(predicate).to_pandas(types_mapper=pandas.ArrowDtype)`.
        Raises `DiagnosticsError` and `ValueError` as `rows` does.
        """
        ...
    def reports(self) -> list[Diagnostic]:
        """Returns the diagnostics that the methods reported so far,
        such as the warnings about the program and its imports.
        """
        ...
    def evaluation_error_counts(self) -> dict[str, int]:
        """Returns the number of evaluation errors of all rule applications, by kind,
        such as `{"division by zero": 1}`. Kinds without errors are left out.

        An *evaluation error* is an operation whose result has no value,
        such as a division by zero. The fact that needs the value is not inferred.
        """
        ...
    @property
    def input_fact_count(self) -> int:
        """Returns the number of facts that the program was given: the facts that it states,
        the rows that its imports read, and the rows added through `add_rows`.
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
    def statistics(self) -> dict[str, int]:
        """Returns the wall-clock time that reasoning spent in each of its phases, in nanoseconds.

        The keys are `read`, the time of reading the imports, `apply`, the time of applying the
        rules, `store`, the time of adding the derived facts to their predicates, and
        `consolidate`, the time of merging a predicate's facts between rounds of rule
        applications.
        """
        ...
