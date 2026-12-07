//! The kinds of problems that the type analysis reports.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem that the type analysis found.
    ///
    /// It is a rule that can never fire, a test against a type name that is always true,
    /// a value outside the type that `@declare` or `@parameter` declares for it,
    /// a value that cannot be shown to fit that type, or two type names that meet.
    pub enum TypeError {
        NeverFires
            => NEVER_FIRES = 2501, warning, "this rule can never fire",
               explain "No facts can satisfy the body of the rule, or none yield a value its \
                        head aggregates. This follows from the types of values its \
                        predicates can hold, or from a condition without variables that is \
                        undefined, for example because it divides by zero. The \
                        labels and notes show what rules out every match.";
        ConditionAlwaysTrue
            => CONDITION_ALWAYS_TRUE = 2502, warning, "this condition is always true",
               explain "A condition tests a value against a type name with `isType`, and \
                        every value that the rule reads passes. A type name is not part of \
                        a value, so the test checks only the type that the name stands \
                        for: with `@type city = iri`, `isType(?x, city)` is true for every \
                        iri. A value that has another type name keeps it.";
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
               hint "declare the predicate before it has facts, or replace the program";
        ParameterOutsideType { name: String, declared: String, supplied: String }
            => PARAMETER_OUTSIDE_TYPE = 3207, error,
               "parameter `${name}` is declared as {declared}, but its value has type \
                {supplied}",
               explain "The value of a typed parameter lies outside its declared type.";
        TypeNamesMeet { variable: String, left: String, right: String }
            => TYPE_NAMES_MEET = 3208, error,
               "{variable} has values of type `{left}` and values of type `{right}` in this \
                rule",
               explain "A rule uses one value under two type names of which neither fits \
                        the other: a variable in two atoms, or the two sides of a \
                        comparison. A type name says what a value is meant as, so the rule \
                        mixes two meanings.",
               hint "write `asType(…, <type>)` around the variable at one of the places if \
                     the values are meant to meet";
        CastNotShown { value: String, target: String }
            => CAST_NOT_SHOWN = 3209, error,
               "`asType` is given values of type {value}, which are not shown to be of type \
                {target}",
               explain "`asType` is given a value that cannot be shown to lie in its type. \
                        `asType` tests nothing and only gives a value another type name, so \
                        the value must be known to be of the type apart from its type name.";
    }
}
