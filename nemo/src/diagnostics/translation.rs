//! The kinds of problems in a program that parses but that the engine refuses as written,
//! and of its imports and exports.

use nemo_io::sparql::QueryError;
use nemo_physical::{
    diagnostic_kinds,
    diagnostics::{Count, Diagnostic},
};

use crate::model::Span;

diagnostic_kinds! {
    /// A problem in a program that parses but that the engine refuses as written.
    ///
    /// It concerns names, rules, values, declarations or directives that do not fit together.
    pub enum TranslationError {
        Unsupported { what: String }
            => UNSUPPORTED = 2001, error, "{what} is not supported",
               explain "The program uses a feature that Nemo does not support yet. \
                        The message names the feature.";
        IgnoredDirective { directive: String }
            => IGNORED_DIRECTIVE = 2002, warning,
               "unsupported directive `{directive}` is ignored",
               explain "Nemo parses this directive but does not act on it yet, so it has \
                        no effect: a call of the function it declares, as `f(1)`, still \
                        builds a tuple labeled `f`.";
        UndeclaredPrefix { prefix: String }
            => UNDECLARED_PREFIX = 2003, error, "use of undeclared prefix `{prefix}:`",
               explain "A prefixed name uses a prefix that no `@prefix` directive \
                        declares. A name, a `:` and what follows read as a prefixed name if \
                        they touch, as in `wd:42`. With a space after the `:`, as in \
                        `age: 30`, they are a named argument.",
               hint "declare the prefix with `@prefix`, or write a space after the `:` for a \
                     named argument";
        ConflictingBase
            => CONFLICTING_BASE = 2004, error, "`@base` is declared again with a different IRI",
               explain "Two `@base` directives of one program have different IRIs. Relative \
                        names resolve against one base IRI.";
        ArityMismatch { name: String, arity: Count, registered: Count }
            => ARITY_MISMATCH = 2005, error,
               "`{name}` has {arity} argument{arity:#} here, but {registered} elsewhere",
               explain "A predicate is used with two different numbers of arguments. A \
                        predicate has the same number of arguments everywhere.",
               hint "if these are different predicates, rename one of them";
        ConflictingPrefix { prefix: String }
            => CONFLICTING_PREFIX = 2006, error,
               "the prefix `{prefix}:` is declared again with a different IRI",
               explain "Two `@prefix` directives of one program declare the same prefix with \
                        different IRIs. A prefixed name resolves against one IRI per prefix.";
        UnsafeVariable { role: String, variable: String }
            => UNSAFE_VARIABLE = 2101, error,
               "{role} `?{variable}` is not bound in the rule body",
               explain "A variable appears where only variables bound by the rule body \
                        may appear: in the head, in an aggregate or its scope, or in an \
                        expression. A variable is bound if it occurs in a positive body \
                        atom, or if it is assigned from variables that are. A rule that \
                        breaks this is called unsafe.";
        UnboundAcrossNegations { variable: String }
            => UNBOUND_ACROSS_NEGATIONS = 2102, error,
               "`?{variable}` occurs only in negated atoms, and in more than one of them",
               explain "A variable that occurs only in negated atoms may occur in just one of \
                        them, where it stands for any value. This one occurs in several.";
        AnonymousAsValue
            => ANONYMOUS_AS_VALUE = 2103, error,
               "`_` cannot be used here, since it stands for no particular value",
               explain "The anonymous variable `_` matches any value in a body atom, also \
                        inside a pattern such as `(_, ?x)`. It provides no value, so it \
                        cannot be used in a head, an expression, an aggregate, or a \
                        directive option.";
        NotGround
            => NOT_GROUND = 2104, error,
               "a variable cannot occur here",
               explain "A variable appears where only a term without variables is allowed: in \
                        a fact, in the value of a parameter, or in an assignment after the \
                        options of a directive.";
        Unstratified
            => UNSTRATIFIED = 2105, error, "the program is not stratified",
               explain "A predicate depends on itself through negation or aggregation, so \
                        whether one of its facts holds would depend on the absence of facts \
                        that depend on it, or on an aggregate over them. A rule may negate \
                        or aggregate only predicates that do not depend on what the rule \
                        derives.";
        AggregateOutsideHead
            => AGGREGATE_OUTSIDE_HEAD = 2201, error,
               "aggregates are only allowed in rule heads",
               explain "An aggregate appears outside a rule head, for example in a rule \
                        body or in a fact.";
        SeveralAggregates
            => SEVERAL_AGGREGATES = 2202, error,
               "aggregates appear in more than one head atom",
               explain "Aggregates appear in more than one head atom of a rule. All \
                        aggregates of a rule must be in the same head atom.";
        NestedAggregate
            => NESTED_AGGREGATE = 2203, error,
               "an aggregate cannot contain another aggregate",
               explain "An aggregate appears inside the term of another aggregate, as in \
                        `#sum(#count(?x))`. A rule aggregates the matches of its body once, \
                        so it cannot aggregate the results of an aggregate.",
               hint "derive the inner aggregate with one rule, and aggregate its results in \
                     another";
        AggregatedVariableOutside { variable: String }
            => AGGREGATED_VARIABLE_OUTSIDE = 2204, error,
               "`?{variable}` is aggregated, but also occurs outside the aggregate",
               explain "A variable that is aggregated also appears outside the aggregate in \
                        the same head, as a plain term or in an expression around the \
                        aggregate. A variable outside the aggregate makes one group per value \
                        of the variable, so the aggregate would only ever combine that single \
                        value.";
        ScopeVariableKind
            => SCOPE_VARIABLE_KIND = 2205, error,
               "only variables like `?x` can follow `per`",
               explain "An aggregate lists something other than a variable like `?x` after \
                        `per`, such as a parameter `$k` or an existential variable `!z`.";
        LegacyScopeList
            => LEGACY_SCOPE_LIST = 2206, warning,
               "these variables follow a comma instead of `per`",
               explain "An aggregate lists variables after a comma, the old spelling that \
                        the `per` keyword replaced. Both mean the same: a value is counted \
                        once for every different combination of values of the listed \
                        variables.",
               hint "write `#sum(?v per ?w)` instead of `#sum(?v, ?w)`";
        ArgumentCount { operator: String, expected: String, found: usize }
            => ARGUMENT_COUNT = 2301, error,
               "`{operator}` takes {expected}, found {found}",
               explain "A builtin is called with the wrong number of arguments.";
        TooManyArguments { operator: String }
            => TOO_MANY_ARGUMENTS = 2302, error,
               "`{operator}` is called with more than 65535 arguments",
               explain "A builtin is called with more than 65535 arguments, the most that \
                        one call can have.";
        StructureTooLarge
            => STRUCTURE_TOO_LARGE = 2303, error,
               "tuple or map has more than 65535 elements",
               explain "A tuple or map is built from more than 65535 elements, the most that \
                        one tuple or map written in a program can have.";
        ExpressionTooLarge { limit: usize }
            => EXPRESSION_TOO_LARGE = 2304, error,
               "expression uses more than {limit} variables or constants",
               explain "An expression uses more distinct variables, or more constants, than \
                        Nemo allows in one expression.",
               hint "split the expression into several conditions or assignments";
        ConstantExpressionErrors
            => CONSTANT_EXPRESSION_ERRORS = 2305, error,
               "this expression is undefined",
               explain "An expression without variables is undefined, for example because \
                        it divides by zero. The label gives the reason.";
        InvalidLanguageTag { language: String }
            => INVALID_LANGUAGE_TAG = 2306, error, "`{language}` is not a valid language tag",
               explain "A language-tagged string has a tag that is not a valid language \
                        tag.";
        InvalidLiteral { literal: String, datatype: String }
            => INVALID_LITERAL = 2307, error, "`\"{literal}\"` is not a valid `{datatype}`",
               explain "The text of a typed literal is not valid for its datatype, as in \
                        `\"abc\"^^<http://www.w3.org/2001/XMLSchema#integer>`.";
        Unrepresentable
            => UNREPRESENTABLE = 2308, error, "this value is too large",
               explain "A value is larger than Nemo can keep: a string can be at most 4 GiB \
                        long, and a tuple or map can have at most 536,870,911 elements.";
        DuplicateMapKey { key: String }
            => DUPLICATE_MAP_KEY = 2309, error, "duplicate key `{key}` in map",
               explain "A map, or a map type, contains the same key twice.";
        LabeledTupleNamedFields
            => LABELED_TUPLE_NAMED_FIELDS = 2310, error,
               "labeled tuples cannot have named fields",
               explain "A labeled tuple inside a term was written with named fields. The \
                        fields of a tuple are given by position. Only atoms of declared \
                        predicates take named arguments.";
        TypeAsValue
            => TYPE_AS_VALUE = 2311, error,
               "a type cannot be used as a value",
               explain "A type stands where a term is expected. A type is written only as \
                        the second argument of `isType` and `asType`.";
        TypeExpected { operator: String }
            => TYPE_EXPECTED = 2312, error,
               "`{operator}` takes a type as its second argument",
               explain "The second argument of `isType` or `asType` is a term. Both take a \
                        type there, written as in a declaration.";
        DuplicateParameter { name: String }
            => DUPLICATE_PARAMETER = 2401, error, "parameter `${name}` is declared twice",
               explain "Two `@parameter` directives declare the same parameter.";
        ParameterWithoutValue { name: String }
            => PARAMETER_WITHOUT_VALUE = 2402, error, "parameter `${name}` has no value",
               explain "A parameter is declared without a value, and no value was supplied \
                        from outside.",
               hint "supply its value along with the program";
        ParameterCycle { name: String }
            => PARAMETER_CYCLE = 2403, error,
               "parameter `${name}` depends on itself",
               explain "The value of a parameter refers back to the parameter, directly or \
                        through other parameters.";
        UndefinedParameter { name: String }
            => UNDEFINED_PARAMETER = 2404, error, "undefined parameter `${name}`",
               explain "The program refers to a parameter that no `@parameter` declares.";
        DuplicateDeclaration { predicate: String }
            => DUPLICATE_DECLARATION = 3001, error, "`{predicate}` is declared twice",
               explain "A predicate is declared twice, by `@declare` or `@input`.";
        NamedArgumentsUndeclared { predicate: String }
            => NAMED_ARGUMENTS_UNDECLARED = 3002, error,
               "the arguments of `{predicate}` have no declared names",
               explain "An atom names its arguments, but its predicate has no `@declare` \
                        that names them.",
               hint "name the arguments with `@declare`, as `@declare person(name: string, \
                     age: int) .`";
        UnknownArgument { predicate: String, argument: String }
            => UNKNOWN_ARGUMENT = 3003, error,
               "`{predicate}` has no argument named `{argument}`",
               explain "An atom gives an argument by a name that the declaration of its \
                        predicate does not have.";
        ArgumentGivenTwice { argument: String }
            => ARGUMENT_GIVEN_TWICE = 3004, error, "argument `{argument}` is given twice",
               explain "An atom gives the same named argument twice.";
        ArgumentNotGiven { argument: String, predicate: String }
            => ARGUMENT_NOT_GIVEN = 3005, error, "{argument} of `{predicate}` is missing",
               explain "A fact or rule head with named arguments leaves out an argument. \
                        Only body atoms may leave arguments out.";
        UnknownType { name: String }
            => UNKNOWN_TYPE = 3101, error, "cannot find type `{name}`",
               explain "A type expression names a type that is neither a base type nor \
                        defined by a `@type` directive.";
        TypeNameIsBaseType { name: String }
            => TYPE_NAME_IS_BASE_TYPE = 3104, error,
               "`{name}` is a base type and cannot be defined with `@type`",
               explain "A `@type` directive defines the name of a base type.";
        DuplicateType { name: String }
            => DUPLICATE_TYPE = 3106, error, "type `{name}` is defined twice",
               explain "Two `@type` directives give the same type name different definitions.";
        TypeContainsItself { name: String }
            => TYPE_CONTAINS_ITSELF = 3107, error,
               "type `{name}` contains itself outside a tuple or a map",
               explain "A `@type` definition names itself as one of its alternatives, \
                        directly or through other type names. A type may contain itself \
                        only as a component of a tuple or a map, as in \
                        `@type list = nil() | cons(int, list) .`.";
        QualifiedWithoutModules { module: String, name: String }
            => QUALIFIED_WITHOUT_MODULES = 4206, error,
               "`{module}::{name}` refers to a module, but the program uses no modules",
               explain "A qualified name (`module::name`) appears in a program without a \
                        `@use`.",
               hint "use a module with `@use lib::tc { … } .`";
        ImportIntoInput { predicate: String }
            => IMPORT_INTO_INPUT = 4307, error,
               "cannot import into `{predicate}`, which is declared with `@input`",
               explain "An import targets a predicate that the same file declares with \
                        `@input`. The facts of an input come from the predicate a `@use` \
                        binds to it.",
               hint "import into another predicate of this file";
        UnknownFormat { name: String }
            => UNKNOWN_FORMAT = 5001, error, "unknown format `{name}`",
               explain "A directive names a data format that Nemo does not know.",
               hint "name one of the formats csv, tsv, dsv, rdf, ntriples, nquads, turtle, \
                     trig, rdfxml, json, jsonl, parquet, or sparql";
        FeatureUnavailable { what: String, feature: String }
            => FEATURE_UNAVAILABLE = 5002, error,
               "{what} requires the `{feature}` feature, which this build does not have",
               explain "The program uses a feature that this build of Nemo does not \
                        include.",
               hint "use a build of Nemo that has the feature enabled";
        RdfExtensionUnknown
            => RDF_EXTENSION_UNKNOWN = 5003, error,
               "cannot tell the RDF serialization from the resource name",
               explain "The `rdf` format picks its serialization by the extension of the \
                        resource, and the extension is not one it knows.",
               hint "use one of the extensions nt, nq, ttl, trig, or rdf, or name a specific \
                     format such as `turtle`";
        UnknownOption { option: String, format: String }
            => UNKNOWN_OPTION = 5004, error,
               "unknown option `{option}` for the `{format}` format",
               explain "A directive was given an option that its format does not take.";
        DuplicateOption { option: String }
            => DUPLICATE_OPTION = 5005, error, "option `{option}` is given twice",
               explain "A directive gives the same option twice, which leaves open which of \
                        the values holds.";
        OptionMissing { format: String, option: String }
            => OPTION_MISSING = 5006, error,
               "the `{format}` format requires the `{option}` option",
               explain "A directive lacks an option that its format requires.";
        OptionValueType { option: String, expected: String }
            => OPTION_VALUE_TYPE = 5007, error, "option `{option}` must be {expected}",
               explain "A directive option has a value of the wrong type.";
        UnknownOptionValue { option: String, value: String, accepted: String }
            => UNKNOWN_OPTION_VALUE = 5008, error,
               "invalid {option} `{value}`, expected one of: {accepted}",
               explain "A directive option has a value outside the set it accepts.";
        OptionUnevaluable
            => OPTION_UNEVALUABLE = 5009, error, "the expression of this option is undefined",
               explain "A directive option is given an expression that is undefined, for \
                        example because it divides by zero.";
        ReadOptionOnExport { option: String }
            => READ_OPTION_ON_EXPORT = 5010, error, "option `{option}` only applies to imports",
               explain "An export was given an option that only affects reading, such as \
                        `ignore_headers`, `quoting`, `http_headers`, or `on_error`.";
        GuardBoundTwice { name: String }
            => GUARD_BOUND_TWICE = 5011, error, "`?{name}` is assigned twice after the options",
               explain "The assignments after the options of a directive assign the same \
                        variable twice.";
        GuardUnbound { name: String }
            => GUARD_UNBOUND = 5012, error,
               "`?{name}` has no value: nothing after the options assigns it",
               explain "A directive option uses a variable that nothing after the options \
                        assigns, as `?f` is assigned in \
                        `@import p from csv { resource: ?f }, ?f = \"p.csv\" .`";
        ColumnFormatNotName
            => COLUMN_FORMAT_NOT_NAME = 5101, error,
               "expected a column format name, such as int, string, iri, any, or skip",
               explain "The `format` option contains something other than the names of \
                        column formats. A column format is named like the type of its \
                        values, such as `int`, `string` or `iri`, or it is `any`, `json`, \
                        `nemo`, `text` or `skip`. A `?` after a name, as in `int?`, makes the \
                        column allow a missing value.";
        ColumnFormatCount { format: String, columns: Count, found: Count }
            => COLUMN_FORMAT_COUNT = 5102, error,
               "`format` lists {found} column format{found:#}, but the `{format}` source has \
                {columns} column{columns:#}",
               explain "The `format` option lists a different number of column formats \
                        than the source has columns.";
        TermColumnFormat { format: String }
            => TERM_COLUMN_FORMAT = 5103, error,
               "column format `{format}` cannot be used in an RDF or SPARQL import",
               explain "The `format` option of an RDF or SPARQL import names a column \
                        format other than `any` or `skip`. The columns of these sources \
                        hold RDF terms as the source writes them.",
               hint "use `any` to keep the column, or `skip` to drop it";
        WriteOnlyFormat { format: String }
            => WRITE_ONLY_FORMAT = 5104, error,
               "column format `{format}` only applies to exports",
               explain "An import was given a column format that only writes. The `text` \
                        format writes the text of a value without saying what the value is, \
                        so no value can be read back from it.",
               hint "read the column as `string`";
        ColumnNameCount { names: Count, columns: Count }
            => COLUMN_NAME_COUNT = 5105, error,
               "`columns` has {names} name{names:#} for {columns} column{columns:#}",
               explain "The `columns` option names the columns of a resource, one name per \
                        column that is read or written. It has a different number of names \
                        than the `format` option has formats, or than the predicate has \
                        arguments.";
        HeaderOptions
            => HEADER_OPTIONS = 5106, error,
               "`ignore_headers` cannot be combined with `columns`",
               explain "With the `columns` option, the first row of the resource is read \
                        as the header that names the columns, so it is not skipped as well.";
        ImportColumnCount { declared: Count, arity: Count }
            => IMPORT_COLUMN_COUNT = 5109, error,
               "import names {declared} column{declared:#}, but its source has {arity}",
               explain "An import names a different number of column variables than its \
                        source has columns: the variables that the query selects, or the \
                        columns of the file, skipped ones included. An import with atoms in \
                        its `where` clause must name its columns.";
        DuplicateColumnVariable { variable: String }
            => DUPLICATE_COLUMN_VARIABLE = 5110, error,
               "column variable `?{variable}` is named twice",
               explain "An import names the same column variable twice.";
        ParquetArity { resource: String, columns: Count, predicate: String, arity: Count }
            => PARQUET_ARITY = 5111, error,
               "`{resource}` has {columns} column{columns:#}, but `{predicate}` has {arity} \
                argument{arity:#}",
               explain "A Parquet file has a different number of columns than the \
                        predicate it is imported into has arguments.";
        RdfExportArity { columns: Count, layout: String, predicate: String, arity: Count }
            => RDF_EXPORT_ARITY = 5112, error,
               "an RDF export writes {layout}, but `{predicate}` has {arity} \
                argument{arity:#}",
               explain "An RDF export writes a triple or a quad for each fact of its \
                        predicate, so the predicate has three arguments for triples and four \
                        for quads, the graph first.";
        ExportFormatArity { predicate: String, declared: Count, arity: Count }
            => EXPORT_FORMAT_ARITY = 5113, error,
               "`format` lists {declared} column format{declared:#}, but `{predicate}` has \
                {arity} argument{arity:#}",
               explain "The `format` option of an export lists a different number of column \
                        formats than its predicate has arguments.";
        LimitNotACount { value: String }
            => LIMIT_NOT_A_COUNT = 5114, error, "`{value}` is not a valid row limit",
               explain "The `limit` option is not a non-negative integer.",
               hint "give `limit` a non-negative integer, such as `limit: 100`";
        JsonOnlyFormat { format: String }
            => JSON_ONLY_FORMAT = 5115, error,
               "column format `{format}` only applies to JSON",
               explain "An import or export of delimiter-separated values or Parquet was \
                        given a column format that only applies to JSON. The `json` format \
                        reads and writes a JSON value as it is, while a cell of \
                        delimiter-separated values is text, and a cell of Parquet has the type \
                        of its column.",
               hint "use `any` for a value of any kind, or `string` for text";
        BindingsOnFormat { format: String }
            => BINDINGS_ON_FORMAT = 5201, error,
               "a `{format}` import cannot have atoms in its `where` clause, only conditions",
               explain "An import of a format other than `sparql` has atoms in its `where` \
                        clause. Only a SPARQL endpoint can be asked for the rows that match \
                        given values. Conditions over the import's columns are allowed for \
                        every format.";
        BindingVariableUnknown { variable: String }
            => BINDING_VARIABLE_UNKNOWN = 5202, error,
               "`?{variable}` is not a column of the import",
               explain "The `where` clause of an import uses a variable that is not one of \
                        the import's column variables.",
               hint "list the column variables after the predicate, as in \
                     `@import q(?x, ?y) from csv { … } where ?y > 0 .`";
        BindingTermKind
            => BINDING_TERM_KIND = 5203, error,
               "an atom in a `where` clause takes only column variables, `_` and constants",
               explain "An atom in the `where` clause of an import has a term that is \
                        neither a column variable, the anonymous variable `_`, nor a \
                        constant.";
        BindingSelf { predicate: String }
            => BINDING_SELF = 5204, error,
               "the `where` clause of the import of `{predicate}` cannot use `{predicate}` \
                itself",
               explain "An atom in the `where` clause of an import names the predicate of \
                        the import itself.";
        OpaqueQueryBound { reason: String }
            => OPAQUE_QUERY_BOUND = 5205, error,
               "a query using `{reason}` cannot be combined with atoms in the `where` clause",
               explain "The query of an import with atoms in its `where` clause uses \
                        `LIMIT`, `OFFSET`, `SAMPLE`, or a nondeterministic function such as \
                        `RAND()`. These apply to the whole result, so a request for only \
                        some values would not return the matching part of it.",
               hint "remove the atoms from the `where` clause to fetch the whole result once, \
                     or remove the construct from the query";
        BatchNotACount { value: String }
            => BATCH_NOT_A_COUNT = 5206, error, "`{value}` is not a valid batch size",
               explain "The `batch` option is not a positive integer.",
               hint "give `batch` a positive integer, the number of value combinations sent \
                     per request";
        ConditionOnSkippedColumn { variable: String }
            => CONDITION_ON_SKIPPED_COLUMN = 5207, error,
               "`?{variable}` names a skipped column, which no condition can read",
               explain "A condition in the `where` clause of an import reads a column that \
                        the import's format skips. A skipped column is never read, so it has \
                        no value to test.",
               hint "read the column with a format other than `skip`";
        EndpointNotHttp { endpoint: String }
            => ENDPOINT_NOT_HTTP = 5301, error,
               "SPARQL endpoint `{endpoint}` is not an HTTP or HTTPS URL",
               explain "The endpoint of a SPARQL import is not an HTTP or HTTPS URL.";
        NotASparqlQuery { reason: String }
            => NOT_A_SPARQL_QUERY = 5302, error, "invalid SPARQL query: {reason}",
               explain "The query of a SPARQL import is not a valid SPARQL SELECT query.";
        SparqlSelectsNothing
            => SPARQL_SELECTS_NOTHING = 5303, error, "SPARQL query selects no variables",
               explain "The query of a SPARQL import selects no variables, so its result \
                        has no columns.";
        NeverBoundVariable { variable: String }
            => NEVER_BOUND_VARIABLE = 5304, warning,
               "the query selects `?{variable}`, but none of its patterns binds it",
               explain "A SPARQL import's query selects a variable that none of its patterns \
                        binds, so every solution leaves it unbound and the import reads a null \
                        for it.",
               hint "bind the variable in a pattern of the query, or check its spelling";
        BlankNodeBindings { count: Count, resource: String }
            => BLANK_NODE_BINDINGS = 5307, warning,
               "`{resource}` was not asked about {count} combination{count:#} of values with \
                a blank node",
               explain "Nemo asked a SPARQL endpoint only for the results that match certain \
                        values, either because the import has atoms in its `where` clause or \
                        because the rules need only these. A blank node has no name that a \
                        query could use to ask for it, so values with a blank node were not \
                        sent, and the endpoint's results for them are missing. This happens \
                        when rules follow blank nodes, as along an RDF list.",
               note "no query can ask for a blank node",
               hint "fetch the data these rules follow with one query that walks the blank \
                     nodes itself, as with a property path";
        ImportFailed { resource: String, reason: String }
            => IMPORT_FAILED = 5403, warning,
               "could not fetch all of `{resource}`, so its import is empty: {reason}",
               explain "An import marked `on_error: warn` could not fetch its remote \
                        resource, or the server responded only in part. The run continues \
                        without the import's data.";
        RequestsFailed { failed: Count, sent: Count, resource: String, unasked: Count }
            => REQUESTS_FAILED = 5404, warning,
               "{failed} of {sent} request{sent:#} to `{resource}` failed, so the `where` \
                clause got no answer for {unasked} combination{unasked:#} of values",
               explain "Requests of an import marked `on_error: warn` failed. The \
                        responses to the other requests are kept, but the values sent with \
                        the failed requests are not asked again, so the import is \
                        incomplete.";
        OnErrorNotRemote
            => ON_ERROR_NOT_REMOTE = 5405, error,
               "`on_error` is only allowed for remote resources",
               explain "The `on_error` option sets what happens when a fetch fails. It was \
                        given for a resource that is not fetched over HTTP or HTTPS.";
        HeadersNotRemote
            => HEADERS_NOT_REMOTE = 5406, error,
               "`http_headers` is only allowed for remote resources",
               explain "The `http_headers` option was given for a resource that is not \
                        fetched over HTTP or HTTPS.";
        HeaderName { name: String }
            => HEADER_NAME = 5407, error, "`{name}` is not a valid HTTP header name",
               explain "A key of the `http_headers` option is not a valid HTTP header name: a \
                        bare name or a string of letters, digits, and symbols such as `-` \
                        and `_`, without spaces.",
               hint "write a header name of letters, digits, and `-`, such as `\"X-Api-Key\"`";
        HeaderValue { name: String }
            => HEADER_VALUE = 5408, error,
               "expected a string of printable ASCII characters as the value of header \
                `{name}`",
               explain "A value of the `http_headers` option is not a string, or it holds a \
                        character a header cannot carry, such as a line break or a character \
                        outside ASCII.";
        MalformedRows { count: Count, resource: String }
            => MALFORMED_ROWS = 5509, warning,
               "skipped {count} malformed row{count:#} in `{resource}`",
               explain "An import skipped rows that it could not read, for example rows \
                        with the wrong number of fields or with a value its column format \
                        does not accept.";
        MissingValueRows { count: Count, resource: String }
            => MISSING_VALUE_ROWS = 5510, warning,
               "skipped {count} row{count:#} with a missing value in `{resource}`",
               explain "An import skipped rows that have no value in a column whose format \
                        does not allow a missing value, such as an empty cell in an `int` \
                        column. A `?` after the column's format, as in `int?`, reads a \
                        missing value as a null and keeps the row.";
        ExportDropped { dropped: Count, predicate: String }
            => EXPORT_DROPPED = 5511, warning,
               "skipped {dropped} fact{dropped:#} of `{predicate}` that the export format \
                cannot write",
               explain "An export left out facts that its format cannot write: a value \
                        outside the column format a CSV, JSON or Parquet export declares for \
                        it, a term that RDF does not allow in its position, such as a literal \
                        as a subject, a statement that RDF/XML cannot carry, such as one with \
                        a control character in a string or with a predicate that is no name \
                        of an XML element, or the fact of a predicate without arguments, \
                        which a Parquet file cannot hold.";
        StdinReadAgain
            => STDIN_READ_AGAIN = 5512, warning,
               "`<stdin>` can be read only once, so this import is empty",
               explain "An import from standard input, the empty resource, was read again, \
                        for example because a new program or a setting changed the import. \
                        Standard input was read to its end the first time, so the import \
                        gets no rows.";
        NoSuchResource { resource: String }
            => NO_SUCH_RESOURCE = 5513, error, "cannot find resource `{resource}`",
               explain "An import reads a resource that is not remote and that was not \
                        provided in memory. Files are not read here, so an import reads \
                        only the resources that were provided.";
    }
}

impl TranslationError {
    /// Returns the diagnostic for the query of a SPARQL import that does not parse,
    /// at the query's position `query`.
    ///
    /// `base` is the position of the import's `base` option, if the import gives one:
    /// an error in that base is the option's fault.
    pub(crate) fn invalid_query(
        error: QueryError,
        query: Option<Span>,
        base: Option<Option<Span>>,
    ) -> Diagnostic {
        match (error, base) {
            (QueryError::Base { reason, .. }, Some(base)) => {
                Self::option_type("base", "an absolute IRI")
                    .at(base)
                    .with_note(reason)
            }
            (error, _) => Self::NotASparqlQuery {
                reason: error.to_string(),
            }
            .at(query),
        }
    }

    /// Creates the kind for a directive option whose value has the wrong type.
    ///
    /// `option` is the option's name, and `expected` describes the values it accepts,
    /// such as "a string".
    pub(crate) fn option_type(option: &str, expected: &str) -> Self {
        Self::OptionValueType {
            option: option.to_owned(),
            expected: expected.to_owned(),
        }
    }

    /// Creates the kind for a directive option that the format named `format` does not accept.
    pub(crate) fn unknown_option(option: &str, format: &str) -> Self {
        Self::UnknownOption {
            option: option.to_owned(),
            format: format.to_owned(),
        }
    }
}
