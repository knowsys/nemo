//! The text of a query: its algebra written as SPARQL.
//!
//! The text parses back to the query.
//! The `Display` of `spargebra`'s algebra leaves out the brackets of nested operands
//! and the braces of some nested groups,
//! and gives the modifiers of a subquery to the query around it.
//!
//! Adapted from `spargebra` 0.4, copyright (c) 2018 Oxigraph developers, MIT OR Apache-2.0.

// TODO: This module is temporary. Remove it and write a query with `spargebra`'s `Display`
// once a release of `spargebra` writes all of these.

use std::fmt;

use spargebra::{
    algebra::{
        AggregateExpression, AggregateFunction, Expression, GraphPattern, OrderExpression,
        QueryDataset,
    },
    term::{Literal, Variable},
};

use super::algebra;

/// A `SELECT` query as SPARQL text, which parses back to the query.
pub(super) struct QueryText<'a> {
    /// The base IRI that the query declares.
    pub(super) base: Option<&'a str>,
    /// The dataset clause.
    pub(super) dataset: Option<&'a QueryDataset>,
    /// The pattern, with the projection and the solution modifiers at its top.
    pub(super) pattern: &'a GraphPattern,
}

impl fmt::Display for QueryText<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(base) = self.base {
            writeln!(f, "BASE <{base}>")?;
        }

        let select = Select {
            pattern: self.pattern,
            dataset: self.dataset,
        };
        write!(f, "{select}")
    }
}

/// A pattern as a `SELECT`: the query itself, or a subquery.
struct Select<'a> {
    /// The pattern, with the projection and the solution modifiers at its top.
    pattern: &'a GraphPattern,
    /// The dataset clause, which only the query itself has.
    dataset: Option<&'a QueryDataset>,
}

/// The parts at the top of a `SELECT`'s pattern, from the outside in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SelectPart {
    /// `OFFSET` and `LIMIT`.
    Slice,
    /// `DISTINCT` or `REDUCED`.
    Duplicates,
    /// The projected variables.
    Projection,
    /// `ORDER BY`.
    Order,
    /// A value that the projection computes.
    Computed,
}

/// A variable of a projection.
struct Projected<'a> {
    /// The variable.
    variable: &'a Variable,
    /// The expression that the projection computes the variable with, if it does.
    computed: Option<&'a Expression>,
}

impl fmt::Display for Select<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut distinct = false;
        let mut reduced = false;
        let mut order = None;
        let mut offset = 0;
        let mut limit = None;
        let mut projection: Vec<Projected<'_>> = Vec::new();

        // A part that comes out of order belongs to a subquery, which is the body.
        let mut reached = None;
        let mut body = self.pattern;
        loop {
            match body {
                GraphPattern::Slice {
                    inner,
                    start,
                    length,
                } if reached < Some(SelectPart::Slice) => {
                    offset = *start;
                    limit = *length;
                    reached = Some(SelectPart::Slice);
                    body = inner;
                }
                GraphPattern::Distinct { inner } if reached < Some(SelectPart::Duplicates) => {
                    distinct = true;
                    reached = Some(SelectPart::Duplicates);
                    body = inner;
                }
                GraphPattern::Reduced { inner } if reached < Some(SelectPart::Duplicates) => {
                    reduced = true;
                    reached = Some(SelectPart::Duplicates);
                    body = inner;
                }
                GraphPattern::Project { inner, variables }
                    if reached < Some(SelectPart::Projection) =>
                {
                    projection.extend(variables.iter().map(|variable| Projected {
                        variable,
                        computed: None,
                    }));
                    reached = Some(SelectPart::Projection);
                    body = inner;
                }
                GraphPattern::OrderBy { inner, expression }
                    if reached < Some(SelectPart::Order) =>
                {
                    order = Some(expression);
                    reached = Some(SelectPart::Order);
                    body = inner;
                }
                GraphPattern::Extend {
                    inner,
                    variable,
                    expression,
                } if is_computed_in_projection(&projection, variable) => {
                    for projected in &mut projection {
                        if projected.variable == variable {
                            projected.computed = Some(expression);
                        }
                    }

                    reached = Some(SelectPart::Computed);
                    body = inner;
                }
                _ => break,
            }
        }

        f.write_str("SELECT")?;
        if distinct {
            f.write_str(" DISTINCT")?;
        }

        if reduced {
            f.write_str(" REDUCED")?;
        }

        if projection.is_empty() {
            f.write_str(" *")?;
        }

        for Projected { variable, computed } in projection {
            match computed {
                Some(expression) => write!(f, " ({} AS {variable})", Text(expression))?,
                None => write!(f, " {variable}")?,
            }
        }

        if let Some(dataset) = self.dataset {
            write!(f, " {dataset}")?;
        }

        write!(f, " WHERE {{ {} }}", Text(body))?;
        if let Some(order) = order {
            f.write_str(" ORDER BY")?;
            for expression in order {
                write!(f, " {}", Text(expression))?;
            }
        }

        if offset > 0 {
            write!(f, " OFFSET {offset}")?;
        }

        if let Some(limit) = limit {
            write!(f, " LIMIT {limit}")?;
        }

        Ok(())
    }
}

/// Returns whether the projection can compute a variable that the pattern under it defines.
///
/// The variable must be projected,
/// and no value that the projection already computes may read it,
/// since the projection may list that value first, where the variable is not defined yet.
fn is_computed_in_projection(projection: &[Projected<'_>], variable: &Variable) -> bool {
    let projected = projection
        .iter()
        .any(|projected| projected.variable == variable);
    let read = projection
        .iter()
        .filter_map(|projected| projected.computed)
        .any(|computed| may_read(computed, variable));

    projected && !read
}

/// Returns whether an expression may read a variable.
///
/// An `EXISTS` form counts as reading every variable.
fn may_read(expression: &Expression, variable: &Variable) -> bool {
    let mut reads = false;
    algebra::visit_subexpressions(expression, &mut |part| {
        reads |= match part {
            Expression::Variable(read) | Expression::Bound(read) => read == variable,
            Expression::Exists(_) => true,
            _ => false,
        };
    });

    reads
}

/// A part of a query's algebra as SPARQL text.
struct Text<'a, T>(&'a T);

impl fmt::Display for Text<'_, GraphPattern> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            GraphPattern::Bgp { .. } | GraphPattern::Path { .. } | GraphPattern::Values { .. } => {
                write!(f, "{}", self.0)
            }
            GraphPattern::Join { left, right } => {
                write!(f, "{} {}", Leading(left), Following(right))
            }
            GraphPattern::LeftJoin {
                left,
                right,
                expression,
            } => {
                write!(f, "{} OPTIONAL {{ {}", Leading(left), Leading(right))?;
                if let Some(expression) = expression {
                    write!(f, " FILTER({})", Text(expression))?;
                }

                f.write_str(" }")
            }
            GraphPattern::Filter { expr, inner } => {
                write!(f, "{} FILTER({})", Text(&**inner), Text(expr))
            }
            GraphPattern::Union { left, right } => {
                write!(f, "{{ {} }} UNION {{ {} }}", Text(&**left), Text(&**right))
            }
            GraphPattern::Graph { name, inner } => {
                write!(f, "GRAPH {name} {{ {} }}", Text(&**inner))
            }
            GraphPattern::Extend {
                inner,
                variable,
                expression,
            } => write!(
                f,
                "{} BIND({} AS {variable})",
                Leading(inner),
                Text(expression)
            ),
            GraphPattern::Minus { left, right } => {
                write!(f, "{} MINUS {{ {} }}", Leading(left), Text(&**right))
            }
            GraphPattern::Service {
                name,
                inner,
                silent,
            } => {
                let silent = if *silent { " SILENT" } else { "" };
                write!(f, "SERVICE{silent} {name} {{ {} }}", Text(&**inner))
            }
            GraphPattern::Group {
                inner,
                variables,
                aggregates,
            } => {
                f.write_str("{SELECT")?;
                for (variable, aggregate) in aggregates {
                    write!(f, " ({} AS {variable})", Text(aggregate))?;
                }
                for variable in variables {
                    write!(f, " {variable}")?;
                }

                write!(f, " WHERE {{ {} }}", Text(&**inner))?;
                if !variables.is_empty() {
                    f.write_str(" GROUP BY")?;
                    for variable in variables {
                        write!(f, " {variable}")?;
                    }
                }

                f.write_str("}")
            }
            GraphPattern::Project { .. }
            | GraphPattern::Distinct { .. }
            | GraphPattern::Reduced { .. }
            | GraphPattern::Slice { .. }
            | GraphPattern::OrderBy { .. } => {
                let subquery = Select {
                    pattern: self.0,
                    dataset: None,
                };
                write!(f, "{{ {subquery} }}")
            }
        }
    }
}

/// A pattern at the start of a group that has more after it: further elements, or a condition.
///
/// A filter applies to all of its group,
/// so a filtered pattern is written as a group of its own.
struct Leading<'a>(&'a GraphPattern);

impl fmt::Display for Leading<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            GraphPattern::Filter { .. } => write!(f, "{{ {} }}", Text(self.0)),
            other => write!(f, "{}", Text(other)),
        }
    }
}

/// A pattern that follows other elements of its group.
///
/// A filter, an `OPTIONAL`, a `MINUS` and a `BIND` apply to the elements before them,
/// so a pattern that is one of these, or a join that starts with one,
/// is written as a group of its own.
struct Following<'a>(&'a GraphPattern);

impl fmt::Display for Following<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let filtered = matches!(self.0, GraphPattern::Filter { .. });
        if filtered || starts_with_modifier(self.0) {
            write!(f, "{{ {} }}", Text(self.0))
        } else {
            write!(f, "{}", Text(self.0))
        }
    }
}

/// Returns whether a pattern is an `OPTIONAL`, a `MINUS` or a `BIND`,
/// or a join that starts with one.
fn starts_with_modifier(pattern: &GraphPattern) -> bool {
    match pattern {
        GraphPattern::LeftJoin { .. }
        | GraphPattern::Minus { .. }
        | GraphPattern::Extend { .. } => true,
        GraphPattern::Join { left, .. } => starts_with_modifier(left),
        _ => false,
    }
}

impl fmt::Display for Text<'_, Expression> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Expression::NamedNode(node) => write!(f, "{node}"),
            Expression::Literal(literal) => write!(f, "{literal}"),
            Expression::Variable(variable) => write!(f, "{variable}"),
            Expression::Or(left, right) => bracketed(f, left, "||", right),
            Expression::And(left, right) => bracketed(f, left, "&&", right),
            Expression::Equal(left, right) => bracketed(f, left, "=", right),
            Expression::Greater(left, right) => bracketed(f, left, ">", right),
            Expression::GreaterOrEqual(left, right) => bracketed(f, left, ">=", right),
            Expression::Less(left, right) => bracketed(f, left, "<", right),
            Expression::LessOrEqual(left, right) => bracketed(f, left, "<=", right),
            Expression::SameTerm(left, right) => {
                write!(f, "sameTerm({}, {})", Text(&**left), Text(&**right))
            }
            Expression::In(subject, options) => {
                write!(f, "({} IN ", Text(&**subject))?;
                arguments(f, options)?;
                f.write_str(")")
            }
            Expression::Add(left, right) => arithmetic(f, left, "+", right),
            Expression::Subtract(left, right) => arithmetic(f, left, "-", right),
            Expression::Multiply(left, right) => arithmetic(f, left, "*", right),
            Expression::Divide(left, right) => arithmetic(f, left, "/", right),
            Expression::UnaryPlus(inner) => write!(f, "+{}", Operand(inner)),
            Expression::UnaryMinus(inner) => write!(f, "-{}", Operand(inner)),
            Expression::Not(inner) => match inner.as_ref() {
                Expression::Exists(pattern) => {
                    write!(f, "NOT EXISTS {{ {} }}", Text(&**pattern))
                }
                inner => write!(f, "!{}", Operand(inner)),
            },
            Expression::FunctionCall(function, parameters) => {
                write!(f, "{function}")?;
                arguments(f, parameters)
            }
            Expression::Bound(variable) => write!(f, "BOUND({variable})"),
            Expression::Exists(pattern) => write!(f, "EXISTS {{ {} }}", Text(&**pattern)),
            Expression::If(condition, then, otherwise) => write!(
                f,
                "IF({}, {}, {})",
                Text(&**condition),
                Text(&**then),
                Text(&**otherwise)
            ),
            Expression::Coalesce(options) => {
                f.write_str("COALESCE")?;
                arguments(f, options)
            }
        }
    }
}

/// Writes a comparison or a connective, in brackets.
fn bracketed(
    f: &mut fmt::Formatter<'_>,
    left: &Expression,
    operator: &str,
    right: &Expression,
) -> fmt::Result {
    write!(f, "({} {operator} {})", Text(left), Text(right))
}

/// Writes an arithmetic operator between its [operands](Operand).
fn arithmetic(
    f: &mut fmt::Formatter<'_>,
    left: &Expression,
    operator: &str,
    right: &Expression,
) -> fmt::Result {
    write!(f, "{} {operator} {}", Operand(left), Operand(right))
}

/// Writes expressions as a list of arguments, in brackets.
fn arguments(f: &mut fmt::Formatter<'_>, arguments: &[Expression]) -> fmt::Result {
    f.write_str("(")?;
    for (index, argument) in arguments.iter().enumerate() {
        if index > 0 {
            f.write_str(", ")?;
        }

        write!(f, "{}", Text(argument))?;
    }

    f.write_str(")")
}

/// An operand of an arithmetic operator, a sign or a negation.
///
/// An operand that is itself one of these is written in brackets,
/// since none of them is written with brackets of its own.
struct Operand<'a>(&'a Expression);

impl fmt::Display for Operand<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Expression::Add(..)
            | Expression::Subtract(..)
            | Expression::Multiply(..)
            | Expression::Divide(..)
            | Expression::UnaryPlus(_)
            | Expression::UnaryMinus(_)
            | Expression::Not(_) => write!(f, "({})", Text(self.0)),
            other => write!(f, "{}", Text(other)),
        }
    }
}

impl fmt::Display for Text<'_, AggregateExpression> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            AggregateExpression::CountSolutions { distinct: true } => {
                f.write_str("COUNT(DISTINCT *)")
            }
            AggregateExpression::CountSolutions { distinct: false } => f.write_str("COUNT(*)"),
            AggregateExpression::FunctionCall {
                name,
                expr,
                distinct,
            } => {
                let distinct = if *distinct { "DISTINCT " } else { "" };
                write!(f, "{name}({distinct}{}", Text(expr))?;
                if let AggregateFunction::GroupConcat {
                    separator: Some(separator),
                } = name
                {
                    let separator = Literal::new_simple_literal(separator.as_str());
                    write!(f, "; SEPARATOR = {separator}")?;
                }

                f.write_str(")")
            }
        }
    }
}

impl fmt::Display for Text<'_, OrderExpression> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            OrderExpression::Asc(expression) => write!(f, "ASC({})", Text(expression)),
            OrderExpression::Desc(expression) => write!(f, "DESC({})", Text(expression)),
        }
    }
}

#[cfg(test)]
mod tests;
