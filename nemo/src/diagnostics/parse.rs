//! The kinds of problems that the parser reports.

use nemo_physical::diagnostic_kinds;

diagnostic_kinds! {
    /// A problem in the text of a program that keeps the lexer or the parser from reading it.
    pub enum ParseError {
        Expected { expected: String, found: String }
            => EXPECTED = 1001, error, "expected {expected}, found {found}",
               explain "The parser found a word or symbol that cannot be used at its \
                        position, or a text that must be a statement of one kind, such as a \
                        fact to trace, is a statement of another kind. The message names what \
                        was expected there and what was found, and the label points at what \
                        was found. If a statement lacks its last part, such as its `.`, the \
                        next statement is what was found, and the label points at the end of \
                        the statement that lacks the part.";
        UnexpectedCharacter { character: char }
            => UNEXPECTED_CHARACTER = 1002, error, "unexpected character `{character}`",
               explain "The text contains a character that does not start any word or \
                        symbol of the language.";
        TooDeep { limit: usize }
            => TOO_DEEP = 1003, error, "terms are nested more than {limit} levels deep",
               explain "Terms or type expressions are nested deeper than the parser allows. \
                        A format string inside the expression of a format string counts as \
                        a level too.";
        TextTooLarge
            => TEXT_TOO_LARGE = 1004, error, "source is too large: the limit is 4 GiB",
               explain "A program text can be at most 4 GiB long. The parser was given a \
                        longer text.";
        UnterminatedComment
            => UNTERMINATED_COMMENT = 1005, error, "unterminated block comment",
               explain "A block comment begins with `/*` and is not closed by `*/` before \
                        the end of the text, so it would hide all the text after it.";
        UnterminatedString
            => UNTERMINATED_STRING = 1101, error, "unterminated string",
               explain "A string that opens with one `\"` is not closed on its line, or a \
                        string that opens with `\"\"\"` is not closed before the end of the \
                        text. Only a string between `\"\"\"` can span lines.";
        UnterminatedFormatString
            => UNTERMINATED_FORMAT_STRING = 1102, error, "unterminated format string",
               explain "A format string that opens with `f\"` is not closed on its line, \
                        or one that opens with `f\"\"\"` is not closed before the end of the \
                        text. Only a format string between `f\"\"\"` and `\"\"\"` can span \
                        lines.";
        StrayBrace
            => STRAY_BRACE = 1103, error, "unmatched `}}` in format string",
               explain "A closing brace in a format string does not close an embedded \
                        expression. A literal brace is written twice.",
               hint "write `}}` for a literal `}`";
        MalformedNumber
            => MALFORMED_NUMBER = 1104, error, "number is too large",
               explain "A binary, octal or hexadecimal number is larger than 2^128 − 1, or a \
                        decimal number has more digits than Nemo reads.";
        LoneCaret
            => LONE_CARET = 1105, error, "unexpected `^`",
               explain "A single `^` appears. The datatype of a literal is introduced by \
                        two carets, as in \
                        `\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>`, and a power is \
                        written with the builtin `POW`, as in `POW(?x, 2)`.";
        MarkerWithoutName
            => MARKER_WITHOUT_NAME = 1106, error, "expected a name after this character",
               explain "A marker character such as `?`, `!`, `$`, `#`, or `@` must be \
                        directly followed by the name it marks.";
        NulInIri
            => NUL_IN_IRI = 1107, error, "an IRI cannot contain the character `U+0000`",
               explain "An IRI written between angle brackets contains the character U+0000, \
                        as written or as the character escape `\\u0000`. No IRI contains it.",
               hint "percent-encode it as `%00`";
        WhitespaceInIri
            => WHITESPACE_IN_IRI = 1108, error, "an IRI cannot contain whitespace",
               explain "An IRI written between angle brackets contains a space or a tab. \
                        No IRI contains whitespace.",
               hint "percent-encode a space as `%20`";
        UnterminatedIri
            => UNTERMINATED_IRI = 1109, error, "unterminated IRI",
               explain "An IRI begins with `<` where a term is expected, and no `>` closes it \
                        on its line.";
        ExpectedAtom
            => EXPECTED_ATOM = 1201, error, "expected an atom",
               explain "Something other than an atom appears where a head or body atom is \
                        expected. An atom is a predicate applied to terms, as in \
                        `edge(?x, ?y)`. Only a rule's body can negate an atom, as in \
                        `not edge(?x, ?y)` or `~edge(?x, ?y)`, and a condition is negated \
                        with the builtin `NOT`, as in `NOT(?x > 1)`.";
        FactWithSeveralHeads
            => FACT_WITH_SEVERAL_HEADS = 1202, error, "fact has more than one atom",
               explain "A statement without a body lists several atoms. A fact states \
                        exactly one atom.",
               hint "write one fact per atom";
        MixedArguments
            => MIXED_ARGUMENTS = 1203, error, "cannot mix named and positional arguments",
               explain "An atom has both named and positional arguments. Either all \
                        arguments are named, or none is.";
        BuiltinNamedArguments { name: String }
            => BUILTIN_NAMED_ARGUMENTS = 1204, error,
               "builtin `{name}` does not take named arguments",
               explain "A builtin function is called with named arguments. Only atoms of \
                        predicates whose arguments are named by a `@declare` or an `@input` \
                        take named arguments.",
               hint "pass the arguments by position";
        BuiltinLabel { name: String }
            => BUILTIN_LABEL = 1205, error,
               "`{name}` is a builtin and cannot be used as a map label",
               explain "A map is labeled with the name of a builtin function. A builtin \
                        name always calls the builtin, so no value can carry it as a \
                        label.";
        MisplacedAttribute
            => MISPLACED_ATTRIBUTE = 1206, error, "attributes are only allowed before rules",
               explain "An attribute (`#[…]`) is placed before a statement that is not a \
                        rule.";
        UnknownAggregate { name: String, known: String }
            => UNKNOWN_AGGREGATE = 1301, error,
               "unknown aggregate `#{name}`, expected one of {known}",
               explain "The name after `#` is not an aggregate function.";
        EmptyAggregate { kind: String }
            => EMPTY_AGGREGATE = 1302, error, "`{kind}` needs a value to aggregate",
               explain "An aggregate other than `#count` has no aggregated term. Only \
                        `#count()` may be empty.";
        ScopeWithoutValue { kind: String }
            => SCOPE_WITHOUT_VALUE = 1303, error, "`{kind}` needs a value before `per`",
               explain "An aggregate has variables after `per` but no aggregated term. Only \
                        `#count` can do without one.",
               hint "write the aggregated term before `per`";
        UnknownDirective { name: String }
            => UNKNOWN_DIRECTIVE = 1401, error, "unknown directive `@{name}`",
               explain "The name after `@` is not a directive.",
               hint "use one of `@base`, `@prefix`, `@import`, `@export`, `@input`, \
                     `@output`, `@declare`, `@type`, `@parameter`, `@use`, `@module`, \
                     `@define`, or `@extern`";
        ExpectedConnective { connective: String }
            => EXPECTED_CONNECTIVE = 1402, error, "expected `{connective}` before the format",
               explain "An import or export directive lacks the keyword (`from` or `to`) \
                        before its format.";
        NegationInWhere
            => NEGATION_IN_WHERE = 1403, error, "a `where` clause cannot negate an atom",
               explain "The `where` clause of an import holds atoms and conditions over the \
                        import's columns. A negated atom would ask for the values that no \
                        fact of its predicate has, which no import can fetch.";
        BlankNodePrefix
            => BLANK_NODE_PREFIX = 1404, error, "a prefix cannot be named `_`",
               explain "A name that begins with `_:` is a blank node, so no name could be \
                        written with a prefix named `_`.",
               hint "give the prefix another name";
        SuperInsideModuleName
            => SUPER_INSIDE_MODULE_NAME = 1405, error, "`super` can only begin a module name",
               explain "A module name begins with any number of `super` steps, each going \
                        one directory up, followed by directories and the module's file \
                        name, as in `super::util::pairs`. A `super` after a name would go \
                        back up a directory the name just went into.",
               hint "remove `super` together with the name before it";
        DotAfterBlock
            => DOT_AFTER_BLOCK = 1406, error, "unexpected `.` after a `@module` block",
               explain "A `@module` block holds statements as a file does, and ends at its \
                        closing `}` without a `.`.",
               hint "remove the `.`";
        BlocksTooDeep { limit: usize }
            => BLOCKS_TOO_DEEP = 1407, error,
               "`@module` blocks are nested more than {limit} levels deep",
               explain "`@module` blocks are nested inside each other deeper than the parser \
                        allows.";
    }
}
