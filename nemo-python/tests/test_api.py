"""The Python API, end to end: parse, set the program, reason, read back.

Runs against a built `nmo` module (`maturin develop`, or a wheel on the
path)."""

import datetime
import decimal

import pytest

import nmo

ANCESTORS = """
    parent(alice, bob) . parent(bob, carol) .
    ancestor(?x, ?y) :- parent(?x, ?y) .
    ancestor(?x, ?z) :- parent(?x, ?y), ancestor(?y, ?z) .
"""

# The ancestors program, which takes more parents through `add_rows`.
ANCESTORS_INPUT = "@input parent .\n" + ANCESTORS


def reasoned(source=ANCESTORS):
    engine = nmo.Engine()
    engine.set_program(nmo.Program.parse(source))
    engine.reason()
    return engine


def test_programs_parse_and_inspect():
    program = nmo.Program.parse(ANCESTORS, name="ancestors.rls")
    assert program.ok
    assert len(program) == 4
    assert program.predicates == [("ancestor", 2), ("parent", 2)]


def test_parse_is_total_and_reports():
    program = nmo.Program.parse("p(?x :- q(?x) .")
    assert not program.ok
    report = program.diagnostics[0]
    assert report.severity == "error"
    assert report.code == "N1001"
    # The rendering quotes the source.
    assert "p(?x :- q(?x) ." in report.rendered


def test_reasoning_and_rows():
    engine = reasoned()
    rows = engine.rows("ancestor")
    assert len(rows) == 3
    assert (nmo.Iri("alice"), nmo.Iri("carol")) in rows
    assert engine.row_count("ancestor") == 3
    assert engine.derived_fact_count == 3
    assert engine.input_fact_count == 2
    assert engine.argument_types("ancestor") == ["iri", "iri"]


def test_cursors_page_and_report_progress():
    engine = reasoned()
    cursor = engine.cursor("ancestor")
    assert cursor.remaining == 3
    assert set(engine.rows("ancestor")) == set(cursor)


def test_a_cursor_skips_rows_without_reading_them():
    engine = reasoned("n(1) . n(2) . n(3) . n(4) . n(5) .")
    rows = list(engine.cursor("n"))
    cursor = engine.cursor("n")
    assert next(cursor) == rows[0]
    cursor.skip(2)
    assert cursor.remaining == 2
    assert list(cursor) == rows[3:]

    # Skipping more rows than are left ends the cursor.
    cursor = engine.cursor("n")
    cursor.skip(7)
    assert cursor.remaining == 0
    assert list(cursor) == []


def test_a_value_has_the_parts_of_its_term():
    engine = reasoned(
        "@prefix ex: <http://example.org/> .\n"
        'p(ex:stop("Hbf", 1)) .'
    )
    ((value,),) = engine.rows("p")
    parts = engine.term_parts(value)
    assert [(part.role, part.type, part.text) for part in parts] == [
        ("label", "tuple", "ex:stop"),
        ("punctuation", "tuple", "("),
        ("content", "string", '"Hbf"'),
        ("punctuation", "tuple", ", "),
        ("content", "int", "1"),
        ("punctuation", "tuple", ")"),
    ]
    assert parts[0].iri == "http://example.org/stop"
    assert parts[1].iri is None
    assert "".join(part.text for part in parts) == 'ex:stop("Hbf", 1)'

    # Any value has its parts under the program's declarations, such as an IRI.
    (name,) = engine.term_parts(nmo.Iri("http://example.org/a"))
    assert (name.role, name.type, name.text) == ("content", "iri", "ex:a")


def test_an_engine_without_file_access_reads_only_what_it_is_given(tmp_path):
    (tmp_path / "data.csv").write_text("1\n2\n")
    path = tmp_path / "program.rls"
    path.write_text('@import p from csv { resource: "data.csv" } . q(?x) :- p(?x) .')
    engine = nmo.Engine()
    engine.forbid_file_access()
    engine.set_program(nmo.Program.parse_file(str(path)))
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.reason()
    report = refused.value.diagnostics[0]
    assert report.code == "N5513"

    # The resource stands in for the file that the import would read.
    engine.register_resource(report.fields["resource"], "7\n")
    engine.reason()
    assert engine.rows("q") == [(7,)]


def test_setting_a_broken_program_raises_diagnostics():
    engine = nmo.Engine()
    with pytest.raises(nmo.DiagnosticsError) as raised:
        engine.set_program(nmo.Program.parse("q(?x, ?y) :- p(?x) ."))
    report = raised.value.diagnostics[0]
    assert report.code == "N2101"
    assert "not bound" in report.message
    assert report.fields["variable"] == "y"
    label = report.labels[0]
    assert (label.line, label.column) == (1, 7)


def test_a_refused_program_raises_every_error():
    engine = nmo.Engine()
    with pytest.raises(nmo.DiagnosticsError) as raised:
        engine.set_program(
            nmo.Program.parse("p(1) .\nq(?a) :- p(?y) .\nr(?b) :- p(?z) .\n")
        )
    found = [(report.code, report.labels[0].line) for report in raised.value.diagnostics]
    assert found == [("N2101", 2), ("N2101", 3)]


def test_a_refused_setting_raises_every_error():
    engine = nmo.Engine()
    engine.set_program(
        nmo.Program.parse(
            "@declare a(int) .\n@declare b(int) .\n@parameter $v = 1 .\na($v) .\nb($v) .\n"
        )
    )
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.set_parameter("v", "one")
    found = [(report.code, report.labels[0].line) for report in refused.value.diagnostics]
    assert found == [("N3202", 4), ("N3202", 5)]


def test_check_collects_without_setting():
    engine = nmo.Engine()
    reports = engine.check_program(nmo.Program.parse("q(?x, ?y) :- p(?x) ."))
    assert any(report.code == "N2101" for report in reports)


def test_check_does_not_report_what_a_broken_statement_may_give():
    # `p(1` does not parse, and without it the rule could never fire.
    program = nmo.Program.parse("p(1\nq(?x) :- p(?x) .")
    reports = nmo.Engine().check_program(program)
    assert [report.code for report in reports] == ["N1001"]


VALUES = [
    "plain text",
    'with "quotes" and \\ escapes',
    nmo.Iri("alice"),
    nmo.Iri("http://example.org/entry?a=1&b=2"),
    nmo.LanguageString("hallo", "de"),
    True,
    False,
    -42,
    10**25,
    decimal.Decimal("1.5"),
    2.5,
    nmo.Float(2.5),
    datetime.datetime(2024, 3, 1, 12, 30, 0, 250000, tzinfo=datetime.timezone.utc),
    datetime.date(2024, 3, 1),
    datetime.time(12, 30, 0, 250000),
    datetime.time(12, 30, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))),
    datetime.timedelta(days=1, hours=2, microseconds=5),
    -datetime.timedelta(hours=5),
    nmo.Literal("2024-03-01Z", "http://www.w3.org/2001/XMLSchema#date"),
    nmo.Literal("P1Y2M", "http://www.w3.org/2001/XMLSchema#yearMonthDuration"),
    (1, 2),
    ("solo",),
    (1, (2, 3)),
    {nmo.Iri("port"): 8080},
    nmo.Labeled("point", (1, 2)),
    nmo.Labeled("config", {nmo.Iri("port"): 80}),
    nmo.Literal("5cm", "http://example.org/unit"),
]


def test_the_conversion_table_round_trips():
    engine = nmo.Engine()
    engine.add_rows("p", [(value,) for value in VALUES])
    engine.set_program(nmo.Program.parse("@input p . q(?x) :- p(?x) ."))
    engine.reason()
    back = [row[0] for row in engine.rows("q")]
    assert len(back) == len(VALUES)
    for value in VALUES:
        assert value in back, value


def test_python_equality_mirrors_term_identity():
    # An IRI is not the string of its characters; a 32-bit float is not
    # the double of the same value; 1 is not 1.0 — and hashes agree.
    assert nmo.Iri("a") != "a"
    assert nmo.Float(2.5) != 2.5
    assert len({nmo.Iri("a"), "a"}) == 2
    assert nmo.Iri("a") == nmo.Iri("a")
    assert hash(nmo.Iri("a")) == hash(nmo.Iri("a"))


def test_values_render_canonical_term_syntax():
    assert str(nmo.Iri("alice")) == "alice"
    assert str(nmo.LanguageString("hallo", "de")) == '"hallo"@de'
    assert str(nmo.Float(2.5)) == "2.5f"
    assert str(nmo.Null(3)) == "_:3"


def test_nulls_do_not_import():
    engine = nmo.Engine()
    with pytest.raises(ValueError):
        engine.add_rows("p", [(nmo.Null(1),)])


def test_map_keys_that_collapse_in_python_raise():
    # `1` and `true` are distinct terms but one dict key in Python; a map
    # holding both cannot cross without losing a pair, so it raises
    # instead of returning the wrong map.
    engine = nmo.Engine()
    engine.set_program(nmo.Program.parse('m({1: "a", true: "b"}) .'))
    engine.reason()
    with pytest.raises(ValueError, match="`true` and `1`"):
        engine.rows("m")


def test_set_parameter_gives_a_declared_parameter_its_value():
    program = nmo.Program.parse(
        "@parameter $limit: int .\n"
        "n(1) . n(2) . n(3) .\n"
        "small(?x) :- n(?x), ?x < $limit .\n"
    )
    engine = nmo.Engine()
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.set_program(program)
    assert refused.value.diagnostics[0].code == "N2402"
    assert refused.value.diagnostics[0].hints == ["give it a value with `set_parameter`"]

    engine.set_parameter("limit", 3)
    engine.set_program(program)
    engine.reason()
    assert sorted(engine.rows("small")) == [(1,), (2,)]

    # A value for a parameter that the program does not declare is refused, and not set.
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.set_parameter("limt", 4)
    assert refused.value.diagnostics[0].code == "N6006"
    assert not engine.unset_parameter("limt")

    # A value set after the program takes effect at once.
    engine.set_parameter("limit", 4)
    engine.reason()
    assert sorted(engine.rows("small")) == [(1,), (2,), (3,)]


def test_registered_resources_shadow_the_filesystem():
    engine = nmo.Engine()
    engine.register_resource("data.csv", "a,1\nb,2\nc,3\n")
    engine.set_program(
        nmo.Program.parse('@import p from csv { resource: "data.csv" } . q(?x) :- p(?x, ?y) .')
    )
    engine.reason()
    assert engine.row_count("q") == 3


def test_a_removed_resource_is_as_one_that_was_never_provided():
    engine = nmo.Engine()
    engine.forbid_file_access()
    engine.register_resource("p.csv", "1\n")
    engine.register_resource("r.csv", "5\n")
    engine.set_program(
        nmo.Program.parse(
            '@import p from csv { resource: "p.csv", format: (int) } .\n'
            '@import r from csv { resource: "r.csv", format: (int) } .\n'
            "@output p, r ."
        )
    )
    engine.reason()

    assert engine.unregister_resource("p.csv")
    assert not engine.unregister_resource("p.csv")
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.reason()
    report = refused.value.diagnostics[0]
    assert report.code == "N5513"
    assert report.fields["resource"] == "p.csv"
    # The rows of the other import are still read.
    assert engine.rows("r") == [(5,)]


def test_statistics_count_the_time_of_reading_the_imports():
    engine = nmo.Engine()
    engine.register_resource("data.csv", "a,1\nb,2\n")
    engine.set_program(
        nmo.Program.parse('@import p from csv { resource: "data.csv" } . @output p .')
    )
    assert engine.statistics()["read"] == 0
    engine.reason()
    assert engine.statistics()["read"] > 0


CLOSURE = """
    @input edge .
    @output reach .
    reach(?x, ?y) :- edge(?x, ?y) .
    reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
"""

USING_CLOSURE = """
    link(1, 2) . link(2, 3) .
    @use {name} {{ edge: link }} as t .
    out(?x, ?y) :- t::reach(?x, ?y) .
"""


def test_registered_modules_shadow_the_filesystem():
    engine = nmo.Engine()
    engine.register_module("lib::tc", CLOSURE)
    engine.set_program(nmo.Program.parse(USING_CLOSURE.format(name="lib::tc")))
    engine.reason()
    assert engine.row_count("out") == 3
    with pytest.raises(nmo.DiagnosticsError):
        engine.register_module("lib/tc.rls", CLOSURE)


def test_a_module_root_names_the_modules_in_its_directory(tmp_path):
    (tmp_path / "closure.rls").write_text(CLOSURE)
    engine = nmo.Engine()
    engine.register_module_root("shared", str(tmp_path))
    engine.set_program(nmo.Program.parse(USING_CLOSURE.format(name="shared::closure")))
    engine.reason()
    assert engine.row_count("out") == 3
    with pytest.raises(nmo.DiagnosticsError):
        engine.register_module_root("a::b", str(tmp_path))


def test_a_module_and_the_program_that_uses_it_change_together():
    uses = "@use lib::m {{}} as m .\nq(?x) :- m::{offered}(?x) .\n@output q ."
    engine = nmo.Engine()
    engine.register_module("lib::m", "@output p . p(1) .")
    engine.set_program(nmo.Program.parse(uses.format(offered="p")))
    engine.reason()
    assert engine.rows("q") == [(1,)]

    # The engine's program does not fit this text, and keeps the text that it has.
    engine.register_module("lib::m", "@output other . other(2) .")
    engine.reason()
    assert engine.rows("q") == [(1,)]

    engine.set_program(nmo.Program.parse(uses.format(offered="other")))
    engine.reason()
    assert engine.rows("q") == [(2,)]


@pytest.fixture
def server():
    """A local HTTP server serving `/data.csv`, and 404 elsewhere."""
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/data.csv":
                body = b"a,1\nb,2\n"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_error(404)

        def log_message(self, *args):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def test_remote_imports_are_fetched_by_the_run(server):
    engine = nmo.Engine()
    engine.set_program(
        nmo.Program.parse(
            f'@import p from csv {{ resource: "{server}/data.csv" }} . q(?x) :- p(?x, ?y) .'
        )
    )
    engine.reason()
    assert engine.row_count("q") == 2


def test_failed_fetches_fail_the_run_unless_the_import_warns(server):
    missing = f'resource: "{server}/missing.csv"'
    program = nmo.Program.parse(f"@import p from csv {{ {missing} }} . q(?x) :- p(?x) .")
    engine = nmo.Engine()
    engine.set_program(program)
    with pytest.raises(nmo.DiagnosticsError) as raised:
        engine.reason()
    assert raised.value.diagnostics[0].code == "N5401"

    engine = nmo.Engine()
    engine.set_program(
        nmo.Program.parse(f"@import p from csv {{ {missing}, on_error: warn }} . q(?x) :- p(?x) .")
    )
    engine.reason()
    assert engine.row_count("q") == 0


def test_relative_imports_resolve_beside_the_program_file(tmp_path):
    (tmp_path / "data.csv").write_text("1\n2\n")
    path = tmp_path / "program.rls"
    path.write_text('@import p from csv { resource: "data.csv" } . q(?x) :- p(?x) .')
    engine = nmo.Engine()
    engine.set_program(nmo.Program.parse_file(str(path)))
    engine.reason()
    assert engine.row_count("q") == 2


def test_the_import_directory_resolves_every_relative_import(tmp_path):
    (tmp_path / "rows.csv").write_text("1\n")
    engine = nmo.Engine()
    engine.set_import_directory(str(tmp_path))
    program = '@import p from csv { resource: "rows.csv" } . q(?x) :- p(?x) .'
    engine.set_program(nmo.Program.parse(program))
    engine.reason()
    assert engine.row_count("q") == 1


def test_programs_parse_from_files_and_predicates_have_roles(tmp_path):
    (tmp_path / "link.csv").write_text("1,2\n")
    path = tmp_path / "program.rls"
    path.write_text(
        '@import link from csv { resource: "link.csv" } . edge(2, 3) .\n'
        "reach(?x, ?y) :- link(?x, ?y) . reach(?x, ?y) :- edge(?x, ?y) ."
    )
    program = nmo.Program.parse_file(str(path))
    assert program.ok
    engine = nmo.Engine()
    engine.set_import_directory(str(tmp_path))
    engine.set_program(program)
    engine.reason()
    # A fact gives its predicate facts like a rule, so `edge` is intensional.
    assert engine.predicates() == [
        ("edge", 2, "intensional"),
        ("link", 2, "extensional"),
        ("reach", 2, "intensional"),
    ]


def test_arrow_stream_types_uniform_columns():
    pytest.importorskip("pyarrow")
    engine = nmo.Engine()
    engine.add_rows("m", [(i, float(i) / 2, f"row{i}") for i in range(100)])
    engine.set_program(nmo.Program.parse("@input m . out(?a, ?b, ?c) :- m(?a, ?b, ?c) ."))
    engine.reason()
    table = engine.to_arrow("out")
    assert [str(field.type) for field in table.schema] == ["int64", "double", "string"]
    assert table.num_rows == 100


def test_arrow_stream_counts_the_row_of_a_nullary_predicate():
    pytest.importorskip("pyarrow")
    engine = nmo.Engine()
    engine.set_program(nmo.Program.parse("flag() ."))
    engine.reason()
    assert engine.row_count("flag") == 1
    assert len(engine.arrow_stream("flag")) == 1
    assert engine.to_arrow("flag").num_rows == 1


# `kinds` has a column of each kind for which pandas has a column type,
# with dateTimes without an offset and with one.
# `q` has a column with values of several kinds, integers, decimals, dateTimes, tuples, maps
# and nulls. `calendar` has dates, one of them beyond the years of `datetime.date`, and times.
# `clash` has a map whose keys are one dict key in Python,
# `flag` has no columns and `far` has no rows.
FRAMES = """
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
    @input p .
    q(?mixed, ?int, ?decimal, ?datetime, ?tuple, ?map, !null) :-
        p(?mixed, ?int, ?decimal, ?datetime, ?tuple, ?map) .
    kinds(true, 1, 1.5f, 2.5e0, "text", <http://example.org/a>,
        "2026-12-12T10:30:00"^^xsd:dateTime, "2026-12-12T10:30:00+01:00"^^xsd:dateTime) .
    kinds(false, -2, 0.25f, 3.0e0, "more", <http://example.org/b>,
        "2026-12-13T08:00:00"^^xsd:dateTime, "2026-12-13T08:00:00+01:00"^^xsd:dateTime) .
    calendar("2026-12-12"^^xsd:date, "12:30:00"^^xsd:time) .
    calendar("10000-01-01"^^xsd:date, "00:00:00.5"^^xsd:time) .
    clash({1: "a", true: "b"}) .
    flag() .
    link(1, 2) .
    far(?x, ?y) :- link(?x, ?y), ?x > 5 .
"""

FRAME_ROWS = [
    (nmo.Iri("http://example.org/a"), 1, decimal.Decimal("1.5"),
     datetime.datetime(2026, 12, 12, 10, 30), (1, 2), {"a": 1}),
    ("a", 2, 2, datetime.datetime(2026, 1, 1), (3, 4), {"b": "x"}),
    (nmo.LanguageString("eins", "de"), 3, decimal.Decimal("0.25"),
     datetime.datetime(2026, 6, 1, 12), (5, 6), {}),
]


def frames():
    engine = nmo.Engine()
    engine.add_rows("p", FRAME_ROWS)
    engine.set_program(nmo.Program.parse(FRAMES))
    engine.reason()
    return engine


def test_to_pandas_gives_columns_of_pandas_types_where_pandas_has_one():
    pytest.importorskip("pandas")
    pyarrow = pytest.importorskip("pyarrow")
    frame = frames().to_pandas("kinds")
    # pyarrow gives strings the type `str` from pandas 3 on, and `object` before.
    string = str(pyarrow.array(["a"]).to_pandas().dtype)
    assert list(frame.columns) == [f"column{index}" for index in range(8)]
    assert [str(dtype) for dtype in frame.dtypes] == [
        "bool", "int64", "float32", "float64", string, string,
        "datetime64[us]", "datetime64[us, UTC+01:00]"]
    assert set(frame["column4"]) == {"text", "more"}
    # An IRI is a plain string.
    assert set(frame["column5"]) == {"http://example.org/a", "http://example.org/b"}
    assert sorted(frame["column6"]) == [
        datetime.datetime(2026, 12, 12, 10, 30), datetime.datetime(2026, 12, 13, 8)]
    # The offset of the dateTimes is the time zone of their column.
    plus_one = datetime.timezone(datetime.timedelta(hours=1))
    assert sorted(frame["column7"]) == [
        datetime.datetime(2026, 12, 12, 10, 30, tzinfo=plus_one),
        datetime.datetime(2026, 12, 13, 8, tzinfo=plus_one)]


def test_to_pandas_holds_the_values_of_rows_in_every_other_column():
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    engine = frames()
    frame = engine.to_pandas("q")
    assert list(frame.columns) == [f"column{index}" for index in range(7)]
    assert [str(dtype) for dtype in frame.dtypes] == [
        "object", "int64", "object", "datetime64[us]", "object", "object", "object"]
    # The types are compared too, since `Decimal("2.00") == 2`.
    rows = engine.rows("q")
    for index in [0, 1, 2, 4, 5, 6]:
        cells = frame[f"column{index}"].tolist()
        assert [(type(cell), cell) for cell in cells] == [
            (type(row[index]), row[index]) for row in rows], index
    first = frame.set_index("column1").loc[1]
    assert first.tolist()[:5] == [
        nmo.Iri("http://example.org/a"), decimal.Decimal("1.5"),
        datetime.datetime(2026, 12, 12, 10, 30), (1, 2), {"a": 1}]
    assert isinstance(first["column6"], nmo.Null)
    with pytest.raises(ValueError, match="`true` and `1`"):
        engine.to_pandas("clash")


def test_to_pandas_holds_dates_and_times_as_the_values_of_rows():
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    engine = frames()
    frame = engine.to_pandas("calendar")
    assert [str(dtype) for dtype in frame.dtypes] == ["object", "object"]
    rows = engine.rows("calendar")
    for index in range(2):
        cells = frame[f"column{index}"].tolist()
        assert [(type(cell), cell) for cell in cells] == [
            (type(row[index]), row[index]) for row in rows], index
    assert nmo.Literal("10000-01-01", "http://www.w3.org/2001/XMLSchema#date") in (
        frame["column0"].tolist())


def test_to_pandas_keeps_the_rows_without_columns_and_the_columns_without_rows():
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    engine = frames()
    assert engine.to_pandas("flag").shape == (1, 0)
    empty = engine.to_pandas("far")
    assert list(empty.columns) == ["column0", "column1"]
    assert [str(dtype) for dtype in empty.dtypes] == ["object", "object"]
    assert len(empty) == 0


def test_to_arrow_keeps_the_arrow_forms_of_the_columns():
    pyarrow = pytest.importorskip("pyarrow")
    engine = frames()
    iri = engine.to_arrow("kinds").schema.field("column5")
    assert iri.type == pyarrow.string()
    assert iri.metadata[b"ARROW:extension:name"] == b"nemo.iri"
    schema = engine.to_arrow("q").schema
    mixed = schema.field("column0")
    assert mixed.metadata[b"ARROW:extension:name"] == b"nemo.any"
    assert [field.name for field in mixed.type] == ["iri", "string", "langstring"]
    assert schema.field("column4").type == pyarrow.list_(
        pyarrow.field("item", pyarrow.int64(), nullable=False))


def test_rows_import_after_the_fixpoint():
    engine = reasoned(ANCESTORS_INPUT)
    engine.add_rows("parent", [(nmo.Iri("carol"), nmo.Iri("dave"))])
    engine.reason()
    assert engine.row_count("ancestor") == 6
    with pytest.raises(nmo.DiagnosticsError):
        engine.add_rows("unknown", [(1,)])


def test_discarded_rows_can_be_given_again():
    engine = nmo.Engine()
    engine.add_rows("p", [("x",)])
    program = nmo.Program.parse("@input p . @declare p(int) . q(?x) :- p(?x) .")
    with pytest.raises(nmo.DiagnosticsError):
        engine.set_program(program)
    assert engine.discard_added_rows("p")
    assert not engine.discard_added_rows("p")
    engine.add_rows("p", [(2,)])
    engine.set_program(program)
    engine.reason()
    assert engine.row_count("q") == 1


def test_a_program_set_with_more_statements_adds_rules_and_facts():
    engine = reasoned()
    more = nmo.Program.parse(
        "parent(dave, erin) . forebear(?x) :- ancestor(?x, ?y) .", name="more.rls"
    )
    engine.set_program(engine.program() + more)
    engine.reason()
    assert engine.row_count("forebear") == 3

    # A problem of an added statement is located in the text that the statement is from.
    wrong = nmo.Program.parse("\nparent(too, many, columns) .", name="wrong.rls")
    with pytest.raises(nmo.DiagnosticsError) as refused:
        engine.set_program(engine.program() + wrong)
    assert "wrong.rls:2" in str(refused.value)
    assert len(engine.program()) == len(reasoned().program()) + 2


def test_a_program_is_a_sequence_of_statements():
    program = nmo.Program.parse("p(1) . q(?x) :- p(?x) . @output q .")
    assert [str(statement) for statement in program] == [
        "p(1) .",
        "q(?x) :- p(?x) .",
        "@output q .",
    ]
    assert str(program[-1]) == "@output q ."
    with pytest.raises(IndexError):
        program[3]

    # Statements of two texts form one program, and a statement can be left out.
    both = program + nmo.Program.parse("p(2) .")
    kept = nmo.Program(statement for statement in both if str(statement) != "p(1) .")
    assert len(both) == 4 and len(kept) == 3
    engine = nmo.Engine()
    assert engine.program() is None
    engine.set_program(kept)
    engine.reason()
    assert engine.rows("q") == [(2,)]


def test_a_program_keeps_the_diagnostics_of_its_texts():
    broken = nmo.Program.parse("p(1) . q(", name="broken.rls")
    assert not broken.ok and len(broken) == 1
    whole = nmo.Program.parse("r(1) .") + broken
    assert not whole.ok
    assert [diagnostic.code for diagnostic in whole.diagnostics] == [
        diagnostic.code for diagnostic in broken.diagnostics
    ]
    with pytest.raises(nmo.DiagnosticsError):
        nmo.Engine().set_program(whole)


def test_a_new_program_retracts_statements():
    engine = reasoned()
    # Without the recursive rule, only the direct pairs remain.
    engine.set_program(
        nmo.Program.parse(
            "parent(alice, bob) . parent(bob, carol) . ancestor(?x, ?y) :- parent(?x, ?y) ."
        )
    )
    engine.reason()
    assert engine.row_count("ancestor") == 2


def test_evaluation_errors_are_counted_by_kind():
    engine = nmo.Engine()
    engine.set_program(
        nmo.Program.parse("p(1, 0) . p(4, 2) . q(?z) :- p(?x, ?y), ?z = ?x / ?y .")
    )
    engine.reason()
    assert engine.evaluation_error_counts() == {"division by zero": 1}
    assert reasoned().evaluation_error_counts() == {}


def test_discarded_derived_facts_are_derived_again():
    engine = reasoned()
    inputs, derived = engine.input_fact_count, engine.derived_fact_count
    engine.discard_derived_facts()
    assert (engine.input_fact_count, engine.derived_fact_count) == (inputs, 0)
    engine.reason()
    assert engine.derived_fact_count == derived
    with pytest.raises(nmo.DiagnosticsError):
        nmo.Engine().discard_derived_facts()


def test_a_run_cancelled_while_waiting_continues_or_is_discarded():
    import http.server
    import threading

    release = threading.Event()

    class Handler(http.server.BaseHTTPRequestHandler):
        def respond(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            release.wait(10)
            body = b"?c\t?p\n<urn:a>\t<urn:b>\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/tab-separated-values")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = respond

        def log_message(self, *args):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{httpd.server_address[1]}/sparql"
    program = nmo.Program.parse(
        f'@import parent(?c, ?p) from sparql {{ endpoint: <{endpoint}>, '
        f'query: "SELECT ?c ?p WHERE {{ ?c <urn:parent> ?p }}" }} where anc(?c) . '
        "anc(<urn:a>) . anc(?p) :- parent(?c, ?p) ."
    )

    def cancelled_while_waiting():
        engine = nmo.Engine()
        engine.set_program(program)
        threading.Timer(0.2, engine.cancel).start()
        with pytest.raises(nmo.DiagnosticsError) as raised:
            engine.reason()
        assert raised.value.diagnostics[0].code == "N6303"
        with pytest.raises(nmo.DiagnosticsError) as refused:
            engine.set_program(program)
        assert refused.value.diagnostics[0].code == "N6304"
        return engine

    try:
        discarded = cancelled_while_waiting()
        assert discarded.cancel_suspended()
        assert not discarded.cancel_suspended()
        discarded.set_program(nmo.Program.parse("anc(<urn:x>) ."))
        assert discarded.row_count("anc") == 1

        continued = cancelled_while_waiting()
        release.set()
        continued.reason()
        assert continued.row_count("anc") == 2
    finally:
        release.set()
        httpd.shutdown()


def test_cancel_from_another_thread():
    import threading

    source = " ".join(f"edge({i}, {i + 1}) ." for i in range(120))
    source += " path(?x, ?y) :- edge(?x, ?y) . path(?x, ?z) :- edge(?x, ?y), path(?y, ?z) ."
    engine = nmo.Engine()
    engine.set_program(nmo.Program.parse(source))
    threading.Timer(0.01, engine.cancel).start()
    # Either the cancellation landed mid-run (N6301) or the run finished
    # first; resuming reaches the same fixpoint either way.
    try:
        engine.reason()
    except nmo.DiagnosticsError as raised:
        assert raised.diagnostics[0].code == "N6301"
        engine.reason()
    assert engine.row_count("path") == 121 * 120 // 2


def test_ctrl_c_interrupts_a_call_while_it_waits():
    import _thread
    import http.server
    import signal
    import threading

    # The handler simulates Ctrl-C for the request made while `interrupt` is set, and holds
    # the response to it until the test ends, so that the call still waits when the signal
    # arrives.
    interrupt = threading.Event()
    release = threading.Event()

    class Handler(http.server.BaseHTTPRequestHandler):
        def respond(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if interrupt.is_set():
                interrupt.clear()
                _thread.interrupt_main()
                release.wait(10)
            body = b"?c\t?p\n<urn:a>\t<urn:b>\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/tab-separated-values")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = respond

        def log_message(self, *args):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{httpd.server_address[1]}/sparql"
    parents = (
        f'@import parent(?c, ?p) from sparql {{ endpoint: <{endpoint}>, '
        f'query: "SELECT ?c ?p WHERE {{ ?c <urn:parent> ?p }}" }}'
    )
    rule = "anc(?p) :- parent(?c, ?p) ."
    # A process started in the background may ignore SIGINT, and `interrupt_main` then
    # does nothing.
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        # The run fetches the unbound import before it applies a rule, and the bound one in
        # its rule application. Either way, Ctrl-C cancels the run, which stays suspended,
        # and `reason()` continues it.
        unbound = nmo.Program.parse(f"{parents} . {rule}")
        engine = nmo.Engine()
        engine.set_program(unbound)
        interrupt.set()
        with pytest.raises(KeyboardInterrupt):
            engine.reason()
        engine.reason()
        assert engine.row_count("anc") == 1

        bound = nmo.Program.parse(f"{parents} where anc(?c) . anc(<urn:a>) . {rule}")
        engine = nmo.Engine()
        engine.set_program(bound)
        interrupt.set()
        with pytest.raises(KeyboardInterrupt):
            engine.reason()
        assert engine.row_count("anc") == 1
        engine.reason()
        assert engine.row_count("anc") == 2
    finally:
        signal.signal(signal.SIGINT, previous)
        release.set()
        httpd.shutdown()


def test_a_short_run_returns_at_once():
    import statistics
    import time

    # A run that does little returns as soon as it is done,
    # although `reason` polls for Ctrl-C every 50 ms while it runs.
    # The bound is half the polling interval, which leaves room for a debug build or a busy
    # machine.
    bound = 0.025
    program = nmo.Program.parse("p(1) . q(?x) :- p(?x) .")
    runs = []
    for _ in range(20):
        engine = nmo.Engine()
        engine.set_program(program)
        start = time.perf_counter()
        engine.reason()
        runs.append(time.perf_counter() - start)
    assert statistics.median(runs) < bound


def test_trace_returns_the_protocol_dict():
    engine = reasoned()
    response = engine.trace("ancestor(alice, carol)")
    assert response["version"] == 1
    [traced] = response["facts"]
    node = traced["node"]
    assert node["fact"] == "ancestor(alice, carol)"
    assert ":-" in node["rule"]["text"]
    # The chain bottoms out in the input facts of `parent`, which no rule derives.
    leaves = set()

    def walk(node):
        if "rule" not in node:
            leaves.add(node["fact"])
        for premise in node.get("premises", []):
            walk(premise)

    walk(node)
    assert leaves == {"parent(alice, bob)", "parent(bob, carol)"}
    # Every node is one dict, however many derivations use it.
    assert all(
        any(premise is listed for listed in response["nodes"]) for premise in node["premises"]
    )
    # An underivable fact reports so, without a node.
    [missing] = engine.trace(["ancestor(carol, alice)"])["facts"]
    assert missing["node"] is None


def test_trace_ascii_renders_trees():
    engine = reasoned()
    ascii_tree = engine.trace_ascii("ancestor(alice, bob)")
    assert ":-" in ascii_tree and "parent" in ascii_tree


def test_trace_raises_on_a_dirty_engine():
    engine = reasoned(ANCESTORS_INPUT)
    # Strings would import as plain strings; the program's constants
    # are IRIs.
    engine.add_rows("parent", [(nmo.Iri("carol"), nmo.Iri("dan"))])
    with pytest.raises(nmo.DiagnosticsError):
        engine.trace("ancestor(alice, carol)")
    engine.reason()
    assert engine.trace("ancestor(alice, dan)")["facts"][0]["node"] is not None


def test_tree_queries_expand_server_side():
    engine = reasoned()
    response = engine.tree_for_table(
        {"predicate": "ancestor", "tableEntries": {"queries": ["alice, carol"]}}
    )
    assert response["predicate"] == "ancestor"
    assert len(response["tableEntries"]["entries"]) == 1
    assert not response["tableEntries"]["pagination"]["moreEntriesExist"]
    expansion = response["childInformation"]
    rule = expansion["rule"]
    assert rule["id"] == 3
    assert [atom["name"] for atom in rule["bodyPredicates"]] == ["parent", "ancestor"]
    # Some node bottoms out in an asserted parent fact.
    predicates = set()
    pending = [response]
    while pending:
        node = pending.pop()
        predicates.add(node["predicate"])
        pending.extend(node.get("childInformation", {}).get("children", []))
    assert predicates == {"ancestor", "parent"}
    # The rule's source, for an editor to jump to.
    assert engine.written_rule(rule["id"])["text"] == rule["stringRepresentation"]
    assert engine.written_rule(0) is None


def test_node_queries_return_every_node_of_the_given_shape():
    engine = reasoned()
    nodes = engine.table_entries_for_tree_nodes(
        {
            "predicate": "ancestor",
            "childInformation": {
                "rule": 2,
                "headIndex": 0,
                "children": [{"tableEntries": {"queries": ["alice, bob"]}}],
            },
        }
    )
    assert [node["addressInTree"] for node in nodes] == [[], [0]]
    assert [entry["termTuple"] for entry in nodes[0]["tableEntries"]["entries"]] == [
        ["alice", "bob"]
    ]


def test_retained_import_columns_trace_at_their_written_width():
    program = nmo.Program.parse(
        '@import p from csv { resource: "data.csv", format: (string, string, int) } .\n'
        "big(?x) :- p(?x, ?label, ?n), ?n > 5 . @output big ."
    )
    query = {"predicate": "p", "tableEntries": {"queries": [0]}}

    pruned = nmo.Engine()
    pruned.register_resource("data.csv", "a,label,7\nb,other,2\n")
    pruned.set_program(program)
    pruned.reason()
    # The rules never read `?label`: the import stores without it.
    with pytest.raises(nmo.DiagnosticsError):
        pruned.tree_for_table(query)

    # Retained, the import keeps the column, and the premise of a derived fact shows it.
    retained = nmo.Engine()
    retained.keep_import_columns()
    retained.register_resource("data.csv", "a,label,7\nb,other,2\n")
    retained.set_program(program)
    retained.reason()
    response = retained.tree_for_table(
        {"predicate": "big", "tableEntries": {"queries": [0]}}
    )
    premise = response["childInformation"]["children"][0]["tableEntries"]["entries"][0]
    assert premise["termTuple"] == ['"a"', '"label"', "7"]
    # The row that no rule can use is still left out, so the facts have no entry ids.
    with pytest.raises(nmo.DiagnosticsError):
        retained.tree_for_table(query)


def test_kept_predicates_are_stored_whole():
    program = nmo.Program.parse(
        '@import p from csv { resource: "data.csv", format: (string, string, int) } .\n'
        "big(?x) :- p(?x, _, ?n), ?n > 5 . @output big ."
    )
    engine = nmo.Engine()
    with pytest.raises(ValueError):
        engine.keep_predicates("p")
    engine.keep_predicates(name for name in ["p"])
    engine.register_resource("data.csv", "a,label,7\nb,other,2\n")
    engine.set_program(program)
    engine.reason()
    assert len(engine.rows("p")) == 2


def test_keep_after_set_program_stores_what_the_program_left_out():
    program = nmo.Program.parse(
        '@import p from csv { resource: "data.csv", format: (string, string, int) } .\n'
        '@import m from csv { resource: "missing.csv", format: (int) } .\n'
        "big(?x) :- p(?x, _, ?n), ?n > 5 . @output big ."
    )
    engine = nmo.Engine()
    engine.register_resource("data.csv", "a,label,7\nb,other,2\n")
    engine.set_program(program)
    engine.reason()
    with pytest.raises(nmo.DiagnosticsError):
        engine.rows("p")
    engine.keep_predicates(["p"])
    engine.reason()
    assert len(engine.rows("p")) == 2
    # The file of `m` is missing, which no run noticed, since no output needed `m`.
    engine.keep_predicates(["m"])
    with pytest.raises(nmo.DiagnosticsError):
        engine.reason()
    assert len(engine.rows("p")) == 2
