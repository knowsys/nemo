//! The kinds of problems that the type analysis reports.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem that the type analysis found.
    ///
    /// It is a rule that can never fire, a test against a type name that is always true,
    /// a value outside the type that `@declare` or `@parameter` declares for it,
    /// a value that may be outside that type, or a value used under two type names.
    pub enum TypeError {
        NeverFires
            => NEVER_FIRES = 2501, warning, "this rule can never fire",
               explain "The body of the rule can never match, or its head sums or averages \
                        values that are never numbers. Nemo tells this from the types of the \
                        values that the rule's predicates can have, or from a condition \
                        without variables that is undefined, for example because it divides \
                        by zero. The labels and notes say what keeps the rule from matching.";
        ConditionAlwaysTrue
            => CONDITION_ALWAYS_TRUE = 2502, warning, "this condition is always true",
               explain "A condition tests a value against a type name with `isType`, and \
                        every value that the rule reads passes. A type name is not part of \
                        a value, so the test checks only the type that the name stands \
                        for: with `@type city = iri`, `isType(?x, city)` is true for every \
                        iri, whether it is meant as a city or not.";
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
               explain "A fact has a value of a type that the declaration of its predicate \
                        does not allow for that argument.";
        RuleWritesOutside { written: String, name: String, declared: String }
            => RULE_WRITES_OUTSIDE = 3203, error,
               "this rule derives values of type {written} for an argument of `{name}` that \
                is declared as {declared}",
               explain "A rule derives values of a type that the declaration of the argument \
                        does not allow.";
        RuleMayWriteOutside { written: String, name: String, declared: String }
            => RULE_MAY_WRITE_OUTSIDE = 3204, error,
               "this rule may derive values of type {written} for an argument of `{name}` \
                that is declared as {declared}",
               explain "A rule may derive values of a type that the declaration of the \
                        argument does not allow. Nemo accepts a rule only if every value it \
                        derives for a declared argument is sure to have the declared type. \
                        If the values come from an argument that also has values of other \
                        types, add a condition that keeps only the declared type, or convert \
                        the values.";
        ImportOutsideDeclaration {
            kind: String,
            predicate: String,
            column: usize,
            declared: String,
        } => IMPORT_OUTSIDE_DECLARATION = 3205, error,
               "this import reads values of type {kind} for argument {column} of \
                `{predicate}`, which is declared as {declared}",
               explain "An import may read values of a type that the declaration of the \
                        argument does not allow. Imported values are not checked against the \
                        declaration one by one, so the import must read the column in a \
                        format that only gives values of the declared type. RDF, JSON and \
                        SPARQL imports read values of several types in each column.";
        ExistingValuesExcluded { name: String, column: usize, stored: String }
            => EXISTING_VALUES_EXCLUDED = 3206, error,
               "argument {column} of `{name}` already has values of type {stored}, which this \
                declaration does not allow",
               explain "A predicate was declared after it already had facts, and some of \
                        them have values of a type that the declaration does not allow.",
               hint "declare the predicate before it has facts, or replace the program";
        ParameterOutsideType { name: String, declared: String, supplied: String }
            => PARAMETER_OUTSIDE_TYPE = 3207, error,
               "parameter `${name}` is declared as {declared}, but its value has type \
                {supplied}",
               explain "A parameter has a value of a type other than the one it is declared \
                        with.";
        TypeNameClash { variable: String, left: String, right: String }
            => TYPE_NAME_CLASH = 3208, error,
               "{variable} is used as a `{left}` and as a `{right}` in this rule",
               explain "A rule uses the same value as two different things: a variable \
                        occurs in two atoms whose arguments have different type names, or a \
                        comparison has a different type name on each side. A type name says \
                        what a value stands for, such as a person or a city, so a value that \
                        is both is usually a mistake.";
        CastNotShown { value: String, target: String }
            => CAST_NOT_SHOWN = 3209, error,
               "`asType` is given values of type {value}, which may not be of type {target}",
               explain "`asType` only gives a value another type name. It does not check the \
                        value, so Nemo accepts it only where every value is sure to be of the \
                        type that the name stands for: with `@type city = iri`, \
                        `asType(?x, city)` needs every value of `?x` to be an iri.";
    }
}
