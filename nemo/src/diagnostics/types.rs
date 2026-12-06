//! The kinds of problems that the type analysis reports.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem that the type analysis found.
    ///
    /// It is a rule that can never fire, a value outside the type that `@declare`,
    /// `@parameter` or `@type` declares for it, or a value that cannot be shown to fit that type.
    pub enum TypeError {
        NeverFires
            => NEVER_FIRES = 2501, warning, "this rule can never fire",
               explain "No facts can satisfy the body of the rule, or none yield a value its \
                        head aggregates. This follows from the types of values its \
                        predicates can hold, or from a condition without variables that is \
                        undefined, for example because it divides by zero. The \
                        labels and notes show what rules out every match.";
        DeclaredArity { name: String, declared: Count, arity: Count }
            => DECLARED_ARITY = 3201, error,
               "`{name}` is declared with {declared} argument{declared:#}, but used with \
                {arity}",
               explain "A `@declare` gives a predicate a different number of arguments than \
                        the program uses it with.";
        FactOutsideDeclaration { name: String, column: usize, declared: String, value: String }
            => FACT_OUTSIDE_DECLARATION = 3202, error,
               "argument {column} of `{name}` is declared as {declared}, but this value has \
                type {value}",
               explain "A fact writes a value that the declaration of its predicate \
                        excludes.";
        RuleWritesOutside { written: String, name: String, declared: String }
            => RULE_WRITES_OUTSIDE = 3203, error,
               "this rule derives values of type {written} for an argument of `{name}` that \
                is declared as {declared}",
               explain "A rule derives values that the declaration of an argument \
                        excludes.";
        RuleMayWriteOutside { written: String, name: String, declared: String }
            => RULE_MAY_WRITE_OUTSIDE = 3204, error,
               "this rule may derive values of type {written} for an argument of `{name}` \
                that is declared as {declared}",
               explain "A rule derives values that cannot be shown to fit the declaration \
                        of an argument. Every value of a declared argument must provably \
                        fit, so a value read from an argument of a wider type needs a \
                        condition that keeps only values of the declared type, or a \
                        conversion into it.";
        ImportOutsideDeclaration {
            kind: String,
            predicate: String,
            column: usize,
            declared: String,
        } => IMPORT_OUTSIDE_DECLARATION = 3205, error,
               "this import reads values of type {kind} for argument {column} of \
                `{predicate}`, which is declared as {declared}",
               explain "An import's format reads values that the declaration of an argument \
                        does not contain. The format is the type of what an import reads, \
                        and imported values are not checked against the declaration, so a \
                        declared argument needs a format that reads only values of its \
                        declared type. Formats that read terms, such as RDF, JSON or SPARQL \
                        results, read values of several types into each column.";
        ExistingValuesExcluded { name: String, column: usize, stored: String }
            => EXISTING_VALUES_EXCLUDED = 3206, error,
               "argument {column} of `{name}` already has values of type {stored}, which this \
                declaration does not allow",
               explain "A declaration arrived after facts that its predicate already has, \
                        and it excludes some of them.",
               hint "declare the predicate before loading its data, or replace the program";
        ParameterOutsideType { name: String, declared: String, supplied: String }
            => PARAMETER_OUTSIDE_TYPE = 3207, error,
               "parameter `${name}` is declared as {declared}, but its value has type \
                {supplied}",
               explain "The value of a typed parameter lies outside its declared type.";
        ValueOutsideType { label: String, declared: String, value: String }
            => VALUE_OUTSIDE_TYPE = 3301, error,
               "`{label}` is declared as {declared}, but this value has type {value}",
               explain "A value built with a label does not match the `@type` declared for \
                        that label.";
        ConstructionKind { label: String, declared: String, builds: String }
            => CONSTRUCTION_KIND = 3302, error,
               "`{label}` is declared as {declared}, but this builds a {builds}",
               explain "A value built with a label is a tuple where its `@type` declares a \
                        map, or the reverse.";
        ConstructionSize { label: String, declared: Count, built: Count }
            => CONSTRUCTION_SIZE = 3303, error,
               "`{label}` is declared with {declared} field{declared:#}, but this builds \
                {built}",
               explain "A value built with a label has a different number of fields than \
                        its `@type` declares.";
        TupleFieldOutsideType { label: String, declared: String, value: String }
            => TUPLE_FIELD_OUTSIDE_TYPE = 3304, error,
               "this field of `{label}` is declared as {declared}, but the value has type \
                {value}",
               explain "A field of a labeled tuple holds a value that its `@type` \
                        excludes.";
        MapFieldOutsideType { key: String, label: String, declared: String, value: String }
            => MAP_FIELD_OUTSIDE_TYPE = 3305, error,
               "field `{key}` of `{label}` is declared as {declared}, but the value has type \
                {value}",
               explain "A field of a labeled map holds a value that its `@type` excludes.";
        UnknownField { label: String, declared: String, key: String }
            => UNKNOWN_FIELD = 3306, error,
               "`{label}` has no field `{key}`, since it is declared as {declared}",
               explain "A labeled map has a key that its `@type` does not declare.";
        RuleBuildsOutsideType { label: String, declared: String, built: String }
            => RULE_BUILDS_OUTSIDE_TYPE = 3307, error,
               "`{label}` is declared as {declared}, but this rule builds values of type \
                {built}",
               explain "A rule builds a labeled value from variables whose values the \
                        `@type` of the label excludes.";
        RuleMayBuildOutsideType { label: String, declared: String, built: String }
            => RULE_MAY_BUILD_OUTSIDE_TYPE = 3308, error,
               "`{label}` is declared as {declared}, but this rule may build values of type \
                {built}",
               explain "A rule builds a labeled value whose fields cannot be shown to fit \
                        the `@type` of the label. Every value carrying the label must \
                        provably fit, so a field read from an argument of a wider type needs a \
                        condition that keeps only values of the declared type, or a \
                        conversion into it.";
        DeclaredLabelWrittenOut { name: String }
            => DECLARED_LABEL_WRITTEN_OUT = 3309, error,
               "`{name}` is declared with `@type`, so its fields are not written out again \
                here",
               explain "A type expression writes out the shape of a label that a `@type` \
                        declares. The values carrying the label are exactly the values of \
                        its `@type`, so the label's name is the type.";
    }
}
