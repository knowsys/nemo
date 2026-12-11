"""Writes syntaxes/nemo.tmLanguage.json from the language's own definitions.

The builtin names are read out of `BUILTIN_NAMES` in the engine, so the
grammar cannot drift from the catalogue it highlights; `nemo/tests/integration/grammar.rs`
fails if this file is not re-run after the catalogue changes.

Usage: python tools/grammar.py
"""

import io
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
NAMES = os.path.join(ROOT, "nemo-physical", "src", "value", "name.rs")
AGGREGATION = os.path.join(ROOT, "nemo", "src", "model", "term", "aggregate.rs")
TARGET = os.path.join(os.path.dirname(HERE), "syntaxes", "nemo.tmLanguage.json")

# What a name is made of, exactly as `NameKind` in nemo-physical has it:
# letters are those of Turtle's and SPARQL's names (`PN_CHARS_BASE`), and
# a few marks, such as combining accents, continue a name too. `%`
# continues a name, which is why a `%` inside one does not open a
# comment. A `-` joins two parts of a name without a marker (`my-lib`)
# where a letter, digit, `_` or mark follows it; a name behind a marker
# (`?x`, `$x`, `@use`, `#sum`) has no `-`, so `?x-1` subtracts.
LETTER = (
    r"A-Za-z\x{00C0}-\x{00D6}\x{00D8}-\x{00F6}\x{00F8}-\x{02FF}"
    r"\x{0370}-\x{037D}\x{037F}-\x{1FFF}\x{200C}-\x{200D}\x{2070}-\x{218F}"
    r"\x{2C00}-\x{2FEF}\x{3001}-\x{D7FF}\x{F900}-\x{FDCF}\x{FDF0}-\x{FFFD}"
    r"\x{10000}-\x{EFFFF}"
)
MARK = r"\x{00B7}\x{0300}-\x{036F}\x{203F}-\x{2040}"
CONTINUES = f"[{LETTER}{MARK}0-9_%]"
CONTINUES_JOINED = f"[{LETTER}{MARK}0-9_]"
MARKED_NAME = f"[{LETTER}_]{CONTINUES}*"
NAME = rf"{MARKED_NAME}(?:-{CONTINUES_JOINED}{CONTINUES}*)*"
# A local name after a prefix's `:`, or a blank node label after `_:`, may
# also start with a digit (`wd:42`), and a `.` joins two of its parts as a
# `-` does (`ex:v1.2`). It is empty where the `:` ends the term (`ex:`):
# before a closing bracket, a `,`, the end of a statement, or an operator
# that cannot start a term (a `<` only with `=` or a space after it, since
# `<…>` is an IRI).
# The parser also reads a `:` at the end of the text that way; a line
# ending there is not taken for it, since the term may well continue on
# the next line.
LOCAL_NAME = rf"[{LETTER}0-9_]{CONTINUES}*(?:[-.]{CONTINUES_JOINED}{CONTINUES}*)*"
ENDS_TERM = r"\s*(?:[),.\]}|*/>=]|:-|->|!=|<[=\s]|\^\^)"
NOT_MARKED_NAME = f"(?!{CONTINUES})"
NOT_NAME = f"(?!{CONTINUES}|-{CONTINUES_JOINED})"
# No match starts inside a hyphenated name, since the name patterns take
# it whole; looking behind for a `-` too would leave the `1` of `?x-1`
# uncoloured.
AFTER_NAME = f"(?<!{CONTINUES})"
# What a term starts with after the word `not`: a name, a variable, a
# literal, an IRI (a `<` without `=` or a space after it), or the `:` of
# the empty prefix.
STARTS_NEGATED = rf"[{LETTER}_0-9?$\"]|!(?!=)|<(?![=\s])|:(?=[{LETTER}_0-9])"
# What follows an atom's predicate: its arguments.
CALLED = r"(?=\s*\()"
# What follows the label of a tuple or a map: the tuple's arguments, or
# the map's `{`. The parser takes a name as a map's label only where the
# `{` touches it; after a space, as in the `csv { … }` of an import, the
# braces hold options.
LABELLED = r"(?=\s*\(|\{)"
# A tuple or a map that starts with its label, as a lookahead.
LABELLED_TERM = rf"(?:{NAME}::{NAME}|{NAME}:{LOCAL_NAME}|{NAME}){LABELLED}"
# The `.` that ends a statement. A bracket left open, as while it is
# being typed, closes there, so that it does not recolour the rest of
# the file.
STATEMENT_END = r"(?=\.(?:\s|$))"

DIRECTIVES = [
    "base", "declare", "define", "export", "extern", "import",
    "input", "module", "output", "parameter", "prefix", "type", "use",
]
# The base types and the column formats: one vocabulary where a type
# has a strict reading, plus the formats `json`, `nemo` and `skip`.
TYPES = ["any", "string", "langstring", "iri", "int", "double", "float", "decimal", "number", "datetime", "date", "time", "duration", "daytimeduration", "yearmonthduration", "bool", "null", "tuple", "map", "json", "nemo", "skip"]
# The aggregate scope word: `#sum(?v per ?w)`.
# Only before a variable sigil, so the plain constant `per` keeps its
# constant colour.
SCOPES = ["per"]

DIRECTIVE = {"name": "keyword.control.directive.nemo"}
CONNECTIVE = {"name": "keyword.control.connective.nemo"}
# A constant wears two scopes: VS Code's own themes colour
# `variable.other.constant` and leave `constant.other` plain, most other
# themes do the reverse, and the inner scope wins where a theme colours it.
CONSTANT = "variable.other.constant.nemo constant.other.nemo"
# The label of a tuple or a map, as `point` in `point(1, 2)`, has a colour
# apart from predicates and constants: themes colour it as a type, which
# is also how a label reads in a `@type` definition.
LABEL = "entity.name.type.label.nemo"
# An option's key, scoped like a JSON key rather than as a type.
OPTION = {"name": "support.type.property-name.nemo"}
TERMINATOR = {"name": "punctuation.terminator.statement.nemo"}
SECTION = {"name": "punctuation.section.nemo"}
# A directive's predicate, written right after the directive: the
# captures are its prefix or module name, the separator, and the name.
PREDICATE = rf"(?:\s*(?:({NAME})(::?))?({NAME}))?"
PREDICATE_CAPTURES = {
    "2": {"name": "entity.name.namespace.nemo"},
    "3": {"name": "punctuation.separator.namespace.nemo"},
    "4": {"name": "entity.name.function.nemo"},
}


# What a statement holds, outside the words a directive gives meaning to.
# At this level, a name applied to arguments is an atom's predicate.
STATEMENT = [
    "comment", "attribute", "language-tag", "prefix-declaration",
    "import-statement", "declare-statement", "type-statement",
    "parameter-statement", "module-block", "directive-statement",
    "directive", "aggregate", "format-string-block", "format-string",
    "string-block", "string", "iri", "number", "variable", "boolean",
    "negation-word", "builtin",
    "qualified-call", "qualified-term-label", "qualified",
    "prefixed-call", "prefixed-term-label", "prefixed",
    "predicate", "term-label",
    "aggregate-scope", "label", "constant", "operand", "parenthesized",
    "operator", "punctuation",
]
# The same inside a term, where a name applied to arguments labels a
# tuple, and braces hold a map.
TERM = [name for name in STATEMENT if name not in ("qualified-call", "prefixed-call", "predicate")]
TERM.insert(TERM.index("operator"), "braced")


def includes(names):
    return [{"include": f"#{name}"} for name in names]


def builtins():
    """The builtin names the engine accepts, from its own list."""
    source = io.open(NAMES, encoding="utf-8").read()
    start = source.index("pub const BUILTIN_NAMES:")
    end = source.index("];", start)
    return re.findall(r'"([A-Za-z0-9_]+)"', source[start:end])


def aggregates():
    """The aggregate names, from what the engine calls each one."""
    source = io.open(AGGREGATION, encoding="utf-8").read()
    body = source.split("pub fn name(&self)")[1].split("pub fn from_name")[0]
    return re.findall(r'=> "([a-z]+)"', body)


def alternation(words):
    """The words as one regex alternation, longest first so that a
    prefix of another word cannot win."""
    return "|".join(sorted(words, key=len, reverse=True))


def grammar():
    return {
        "$schema": "https://raw.githubusercontent.com/martinring/tmlanguage/master/tmlanguage.json",
        "name": "Nemo",
        "scopeName": "source.nemo",
        "patterns": [{"include": "#any"}],
        "repository": {
            "any": {"patterns": includes(STATEMENT)},
            "term": {"patterns": includes(TERM)},
            # `@prefix ex: <iri> .` in one stroke, so the declared prefix
            # gets its namespace colour rather than reading as a label.
            "prefix-declaration": {
                "match": rf"(@prefix){NOT_MARKED_NAME}\s*({NAME})?(:)",
                "captures": {
                    "1": DIRECTIVE,
                    "2": {"name": "entity.name.namespace.nemo"},
                    "3": {"name": "punctuation.separator.namespace.nemo"},
                },
            },
            # The words a directive gives meaning to (types, formats,
            # options, and connectives like `from`) are keywords only
            # where that directive reads them, and ordinary names
            # everywhere else. So each directive that reads such words
            # is a region of its own.
            #
            # `@import p from format { key: value, … }`, and `@export p to …`.
            "import-statement": {
                "begin": rf"(@(?:import|export)){NOT_MARKED_NAME}{PREDICATE}",
                "beginCaptures": {"1": DIRECTIVE, **PREDICATE_CAPTURES},
                "end": r"\.",
                "endCaptures": {"0": TERMINATOR},
                "patterns": [
                    {"include": "#comment"},
                    {"include": "#import-format"},
                    {"include": "#import-where"},
                    {"include": "#import-options"},
                    {"include": "#parenthesized"},
                    {"include": "#any"},
                ],
            },
            # `from` or `to`, and the format after it, which may be on
            # the next line.
            "import-format": {
                "begin": rf"{AFTER_NAME}(from|to){NOT_NAME}(?!\s*\()",
                "beginCaptures": {"1": CONNECTIVE},
                "end": rf"({NAME})|(?=[^\s%])",
                "endCaptures": {"1": {"name": "support.type.nemo"}},
                "patterns": [{"include": "#comment"}],
            },
            # An import's `where` clause of binding atoms.
            "import-where": {
                "match": rf"{AFTER_NAME}where{NOT_NAME}(?!\s*\()",
                "name": CONNECTIVE["name"],
            },
            # The option block: every key is an option, whatever its
            # name, and `format`'s value is column types.
            "import-options": {
                "begin": r"\{",
                "end": r"\}",
                "beginCaptures": {"0": SECTION},
                "endCaptures": {"0": SECTION},
                "patterns": [
                    {"include": "#comment"},
                    {"include": "#column-formats"},
                    {"match": rf"{AFTER_NAME}{NAME}(?=\s*:(?!{CONTINUES}|:)(?!{ENDS_TERM}))", **OPTION},
                    {"include": "#braced"},
                    {"include": "#parenthesized"},
                    {"include": "#any"},
                ],
            },
            # `format: (int, nemo)`, or a single format.
            "column-formats": {
                "begin": rf"{AFTER_NAME}(format)\s*(:)(?!{CONTINUES}|[:-])",
                "beginCaptures": {
                    "1": OPTION,
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                },
                "end": r"(?=[,}])",
                "patterns": [
                    {"include": "#type-tuple"},
                    {"include": "#type-expression"},
                ],
            },
            # Brackets hold terms, so a name applied to arguments inside
            # them labels a tuple; inside a directive, they also keep the
            # directive's own words from being read there.
            "parenthesized": {
                "begin": r"\(",
                "end": rf"\)|{STATEMENT_END}",
                "beginCaptures": {"0": SECTION},
                "endCaptures": {"0": SECTION},
                "patterns": [{"include": "#term"}],
            },
            "braced": {
                "begin": r"\{",
                "end": rf"\}}|{STATEMENT_END}",
                "beginCaptures": {"0": SECTION},
                "endCaptures": {"0": SECTION},
                "patterns": [{"include": "#term"}],
            },
            # A tuple or a map after a comparison or an arithmetic
            # operator, as in `?p = point(?x, 2)`: its label and brackets.
            "operand": {
                "begin": rf"(?:(!==|!=|==|>=|<=|=|>|<)|([+\-*/]))(?=\s*(?:{LABELLED_TERM}|\{{))",
                "beginCaptures": {
                    "1": {"name": "keyword.operator.comparison.nemo"},
                    "2": {"name": "keyword.operator.arithmetic.nemo"},
                },
                "end": rf"(?<=[)}}])|{STATEMENT_END}",
                "patterns": [{"include": "#term"}],
            },
            # `@declare p(column, …)`, `@input p(column, …)`, and
            # `@extern f(type, …) -> type`: types after the name.
            "declare-statement": {
                "begin": rf"(@(?:declare|extern|input)){NOT_MARKED_NAME}{PREDICATE}",
                "beginCaptures": {"1": DIRECTIVE, **PREDICATE_CAPTURES},
                "end": r"\.",
                "endCaptures": {"0": TERMINATOR},
                "patterns": [{"include": "#type-expression"}, {"include": "#operator"}],
            },
            # `@type name = type`: the type name, then its definition.
            "type-statement": {
                "begin": rf"(@type){NOT_MARKED_NAME}(?:\s*({NAME}))?",
                "beginCaptures": {"1": DIRECTIVE, "2": {"name": "entity.name.type.nemo"}},
                "end": r"\.",
                "endCaptures": {"0": TERMINATOR},
                "patterns": [{"include": "#type-expression"}, {"include": "#operator"}],
            },
            # `@parameter $name: type = value`: a type after the colon,
            # a term after the `=`.
            "parameter-statement": {
                "begin": rf"(@parameter){NOT_MARKED_NAME}\s*(\${MARKED_NAME})?",
                "beginCaptures": {"1": DIRECTIVE, "2": {"name": "variable.parameter.nemo"}},
                "end": r"\.",
                "endCaptures": {"0": TERMINATOR},
                "patterns": [
                    {
                        "begin": r"\G\s*(:)",
                        "beginCaptures": {"1": {"name": "punctuation.separator.nemo"}},
                        "end": r"(?=[=.])",
                        "patterns": [{"include": "#type-expression"}],
                    },
                    {"include": "#any"},
                ],
            },
            # Inside the remaining directives, a bare or qualified name is a
            # predicate (`@output result`, `@output t::reach`, a `@use`
            # binding's both sides), so the statement is a region where
            # such names are coloured as predicates instead of as
            # constants. `@define` holds terms and needs no region.
            "directive-statement": {
                "begin": rf"(?=@(?:base|output|use){NOT_MARKED_NAME})",
                "end": r"\.",
                "endCaptures": {"0": TERMINATOR},
                "patterns": [
                    {"include": "#comment"},
                    {"include": "#use-module"},
                    {"include": "#directive"},
                    {"include": "#use-alias"},
                    {"include": "#format-string-block"},
                    {"include": "#format-string"},
                    {"include": "#string-block"},
                    {"include": "#string"},
                    {"include": "#iri"},
                    {"include": "#number"},
                    {"include": "#variable"},
                    {"include": "#boolean"},
                    {"include": "#builtin"},
                    {
                        "match": rf"({NAME})(::)({NAME})",
                        "captures": {
                            "1": {"name": "entity.name.namespace.nemo"},
                            "2": {"name": "punctuation.separator.namespace.nemo"},
                            "3": {"name": "entity.name.function.nemo"},
                        },
                    },
                    {"include": "#prefixed-call"},
                    {"include": "#prefixed"},
                    {
                        "match": rf"{AFTER_NAME}{NAME}",
                        "name": "entity.name.function.nemo",
                    },
                    {"include": "#operator"},
                    {"include": "#punctuation"},
                ],
            },
            # The module a `@use` names, as `super::lib::tc`: directories and
            # the file name, each a namespace, after any `super` steps.
            "use-module": {
                "begin": rf"(@use){NOT_MARKED_NAME}",
                "beginCaptures": {"1": DIRECTIVE},
                "end": rf"(?=[{{.]|{AFTER_NAME}as{NOT_NAME})",
                "patterns": [
                    {"include": "#comment"},
                    {
                        "match": rf"{AFTER_NAME}super{NOT_NAME}",
                        "name": "keyword.other.super.nemo",
                    },
                    {"match": "::", "name": "punctuation.separator.namespace.nemo"},
                    {"match": rf"{AFTER_NAME}{NAME}", "name": "entity.name.namespace.nemo"},
                ],
            },
            # The name of a `@module` block is the namespace that a `@use`
            # of the block names. The statements inside are those of a
            # file, so the block needs no region of its own.
            "module-block": {
                "match": rf"(@module){NOT_MARKED_NAME}(?:\s+({NAME}))?",
                "captures": {
                    "1": DIRECTIVE,
                    "2": {"name": "entity.name.namespace.nemo"},
                },
            },
            # `as t` of a `@use`: the alias is the namespace its
            # `t::name` references wear.
            "use-alias": {
                "match": rf"{AFTER_NAME}(as)\s+({NAME})",
                "captures": {
                    "1": CONNECTIVE,
                    "2": {"name": "entity.name.namespace.nemo"},
                },
            },
            # A type: a base type, the name of a declared type, or a
            # tuple or map type labelled by either. Column and field
            # names wear their labels.
            "type-expression": {
                "patterns": [
                    {"include": "#comment"},
                    {"include": "#label"},
                    {"include": "#variable"},
                    # A name before brackets, a base type's too, labels
                    # the tuple or map type.
                    {"match": rf"{AFTER_NAME}{NAME}(?=\s*[({{])", "name": LABEL},
                    {
                        "match": rf"{AFTER_NAME}(?:{alternation(TYPES)}){NOT_NAME}",
                        "name": "support.type.nemo",
                    },
                    {"match": rf"{AFTER_NAME}{NAME}", "name": "entity.name.type.nemo"},
                    {"include": "#punctuation"},
                ]
            },
            "type-tuple": {
                "begin": r"\(",
                "end": r"\)",
                "beginCaptures": {"0": SECTION},
                "endCaptures": {"0": SECTION},
                "patterns": [{"include": "#type-tuple"}, {"include": "#type-expression"}],
            },
            # A `%` opens a comment only where a name is not being
            # written: `Hello%20World` is one name, and the name pattern
            # consumes it before this is ever tried at that position.
            "comment": {
                "name": "comment.line.percentage.nemo",
                "begin": "%",
                "end": "$",
                "beginCaptures": {"0": {"name": "punctuation.definition.comment.nemo"}},
            },
            "attribute": {
                "name": "meta.attribute.nemo",
                "begin": r"(#\[)",
                "end": r"(\])",
                "beginCaptures": {"1": {"name": "punctuation.definition.attribute.nemo"}},
                "endCaptures": {"1": {"name": "punctuation.definition.attribute.nemo"}},
                "patterns": [
                    {"match": NAME, "name": "entity.other.attribute-name.nemo"},
                    {"include": "#any"},
                ],
            },
            # A language tag is an `@` touching a closing quote; every
            # other `@` opens a directive.
            "language-tag": {
                "match": r'(?<=")(@)([A-Za-z_][A-Za-z0-9_%]*(?:-[A-Za-z0-9][A-Za-z0-9_%]*)*)',
                "captures": {
                    "1": {"name": "punctuation.definition.tag.nemo"},
                    "2": {"name": "entity.name.tag.language.nemo"},
                },
            },
            # The marker is part of the keyword: themes rarely colour
            # `punctuation.definition.*`, and a bare `@` next to a
            # coloured word reads as a mistake.
            "directive": {
                "match": rf"@(?:{alternation(DIRECTIVES)}){NOT_MARKED_NAME}",
                "name": "keyword.control.directive.nemo",
            },
            "aggregate": {
                "match": rf"#(?:{alternation(aggregates())}){NOT_MARKED_NAME}",
                "name": "keyword.other.aggregate.nemo",
            },
            "format-string-block": {
                "name": "string.quoted.triple.nemo",
                "begin": 'f"""',
                "end": '"""',
                "beginCaptures": {"0": {"name": "punctuation.definition.string.begin.nemo"}},
                "endCaptures": {"0": {"name": "punctuation.definition.string.end.nemo"}},
                "patterns": [{"include": "#interpolation"}, {"include": "#escape"}],
            },
            "format-string": {
                "name": "string.quoted.double.nemo",
                "begin": 'f"',
                "end": '"',
                "beginCaptures": {"0": {"name": "punctuation.definition.string.begin.nemo"}},
                "endCaptures": {"0": {"name": "punctuation.definition.string.end.nemo"}},
                "patterns": [{"include": "#interpolation"}, {"include": "#escape"}],
            },
            "interpolation": {
                "patterns": [
                    # A doubled brace is a brace, not an expression.
                    {"match": r"\{\{|\}\}", "name": "constant.character.escape.nemo"},
                    {
                        "name": "meta.embedded.expression.nemo",
                        "begin": r"\{",
                        "end": r"\}",
                        "beginCaptures": {
                            "0": {"name": "punctuation.section.embedded.begin.nemo"}
                        },
                        "endCaptures": {"0": {"name": "punctuation.section.embedded.end.nemo"}},
                        "patterns": [{"include": "#term"}],
                    },
                ]
            },
            "string-block": {
                "name": "string.quoted.triple.nemo",
                "begin": '"""',
                "end": '"""',
                "beginCaptures": {"0": {"name": "punctuation.definition.string.begin.nemo"}},
                "endCaptures": {"0": {"name": "punctuation.definition.string.end.nemo"}},
                "patterns": [{"include": "#escape"}],
            },
            "string": {
                "name": "string.quoted.double.nemo",
                "begin": '"',
                "end": '"',
                "beginCaptures": {"0": {"name": "punctuation.definition.string.begin.nemo"}},
                "endCaptures": {"0": {"name": "punctuation.definition.string.end.nemo"}},
                "patterns": [{"include": "#escape"}],
            },
            # The escapes of `Escape::in_string` in nemo-physical; anything
            # else keeps its backslash, so `\w` or `\b` in a regex is not an
            # error.
            "escape": {
                "match": r"\\(?:[\\\"'ntrf]|u[0-9A-Fa-f]{4}|U[0-9A-Fa-f]{8})",
                "name": "constant.character.escape.nemo",
            },
            # `<` opens an IRI only when a `>` follows before any
            # whitespace; otherwise it is the comparison operator.
            "iri": {
                "match": r"<[^\s>]*>",
                "name": "variable.other.constant.nemo constant.other.iri.nemo",
            },
            "number": {
                "patterns": [
                    {
                        "match": rf"{AFTER_NAME}0b[01]+",
                        "name": "constant.numeric.binary.nemo",
                    },
                    {
                        "match": rf"{AFTER_NAME}0o[0-7]+",
                        "name": "constant.numeric.octal.nemo",
                    },
                    {
                        "match": rf"{AFTER_NAME}0x[0-9a-fA-F]+",
                        "name": "constant.numeric.hex.nemo",
                    },
                    {
                        # The `f`/`d` suffix is only a suffix when no name
                        # character follows it: `1fx` is `1` and `fx`.
                        "match": (
                            rf"{AFTER_NAME}[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"
                            rf"(?:[fFdD]{NOT_MARKED_NAME})?"
                        ),
                        "name": "constant.numeric.decimal.nemo",
                    },
                ]
            },
            "variable": {
                "patterns": [
                    {
                        "match": rf"\?{MARKED_NAME}",
                        "name": "variable.other.nemo",
                    },
                    {
                        "match": rf"!{MARKED_NAME}",
                        "name": "variable.other.existential.nemo",
                    },
                    {
                        "match": rf"\${MARKED_NAME}",
                        "name": "variable.parameter.nemo",
                    },
                    {
                        "match": rf"{AFTER_NAME}_{NOT_NAME}",
                        "name": "variable.language.anonymous.nemo",
                    },
                ]
            },
            # Applied to arguments, `true` and `false` name a predicate
            # or a function term.
            "boolean": {
                "match": rf"{AFTER_NAME}(?:true|false){NOT_NAME}(?!\s*\()",
                "name": "constant.language.boolean.nemo",
            },
            # `not p(?x)` and `NOT p(?x)` negate an atom, as `~` does: the
            # word negates where a term follows it after a space, so that
            # `NOT(…)` stays a call, `not = ?x` a constant and `not:p` a
            # prefix. The word is scoped as a keyword: the default themes
            # give an operator the colour of plain text, which suits `~`
            # but would leave a word looking like a name.
            "negation-word": {
                "match": rf"{AFTER_NAME}(?:not|NOT){NOT_NAME}(?=\s+(?:{STARTS_NEGATED}))",
                "name": "keyword.other.negation.nemo",
            },
            # Builtin names are reserved exactly as written, like the
            # aggregates; scoped as keywords, they also stand apart from
            # predicates in themes that colour `support.function` and
            # `entity.name.function` alike.
            "builtin": {
                "match": rf"{AFTER_NAME}(?:{alternation(builtins())}){NOT_NAME}(?=\s*\()",
                "name": "keyword.other.builtin.nemo",
            },
            # A qualified or prefixed name applied to arguments names a
            # predicate at the top of a statement and labels a tuple
            # inside a term; anywhere else it is a constant, like its bare
            # and `<…>` siblings.
            "qualified-call": {
                "match": rf"({NAME})(::)({NAME}){CALLED}",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": "entity.name.function.nemo"},
                },
            },
            "qualified": {
                "match": rf"({NAME})(::)({NAME})",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": CONSTANT},
                },
            },
            "prefixed-call": {
                "match": rf"({NAME})(:)({LOCAL_NAME}){CALLED}",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": "entity.name.function.nemo"},
                },
            },
            # The label of a tuple or a map. At the top of a statement,
            # where the predicate patterns take a name before `(` first,
            # only a map's label is left to these.
            "qualified-term-label": {
                "match": rf"({NAME})(::)({NAME}){LABELLED}",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": LABEL},
                },
            },
            "prefixed-term-label": {
                "match": rf"({NAME})(:)({LOCAL_NAME}){LABELLED}",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": LABEL},
                },
            },
            "term-label": {
                "match": rf"{AFTER_NAME}{NAME}{LABELLED}",
                "name": LABEL,
            },
            "prefixed": {
                "match": rf"({NAME})(:)(?:({LOCAL_NAME})|(?={ENDS_TERM}))",
                "captures": {
                    "1": {"name": "entity.name.namespace.nemo"},
                    "2": {"name": "punctuation.separator.namespace.nemo"},
                    "3": {"name": CONSTANT},
                },
            },
            "predicate": {
                "match": rf"{AFTER_NAME}{NAME}{CALLED}",
                "name": "entity.name.function.nemo",
            },
            # An argument's or a column's `name:`, told from a prefixed
            # name the way the parser tells them apart: a prefixed
            # name's parts all touch, or its `:` ends the term.
            "label": {
                "match": rf"{AFTER_NAME}{NAME}(?=\s*:(?!{CONTINUES}|:)(?!{ENDS_TERM}))",
                "name": "variable.parameter.nemo",
            },
            # `?v per ?w` in aggregates; the lookahead keeps `p(per)`'s
            # constant a constant.
            "aggregate-scope": {
                "match": rf"{AFTER_NAME}(?:{alternation(SCOPES)}){NOT_NAME}(?=\s*[?$!])",
                "name": CONNECTIVE["name"],
            },
            # Every remaining name is an IRI constant in argument
            # position — matched with a scope of its own, and so that a
            # `%` inside one is part of it rather than a comment.
            "constant": {
                "match": rf"{AFTER_NAME}{NAME}",
                "name": CONSTANT,
            },
            "operator": {
                "patterns": [
                    {"match": r":-", "name": "keyword.operator.rule.nemo"},
                    {"match": r"->", "name": "keyword.operator.arrow.nemo"},
                    {"match": r"\^\^", "name": "keyword.operator.datatype.nemo"},
                    # Longest first: `!==` before `!=`, `==` before `=`.
                    {"match": r"!==|!=|==|>=|<=|=|>|<", "name": "keyword.operator.comparison.nemo"},
                    {"match": r"[+\-*/]", "name": "keyword.operator.arithmetic.nemo"},
                    {"match": r"~", "name": "keyword.operator.negation.nemo"},
                ]
            },
            "punctuation": {
                "patterns": [
                    {"match": r"\.", "name": "punctuation.terminator.statement.nemo"},
                    {"match": r",", "name": "punctuation.separator.nemo"},
                    {"match": r"[()\[\]{}]", "name": "punctuation.section.nemo"},
                    {"match": r":", "name": "punctuation.separator.namespace.nemo"},
                ]
            },
        },
    }


def main():
    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    text = json.dumps(grammar(), indent=2) + "\n"
    io.open(TARGET, "w", encoding="utf-8", newline="\n").write(text)
    print(f"wrote {TARGET} with {len(builtins())} builtin names")


if __name__ == "__main__":
    main()
