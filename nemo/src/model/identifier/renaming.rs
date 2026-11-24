//! Renaming the names in a statement, in place.
//!
//! A walk visits every name of a statement together with its *role*,
//! which says what the name means:
//! - a predicate name belongs to the program's namespace;
//! - a constant, a structure label or a datatype means the same in every module;
//! - a format name is matched by its spelling.
//!
//! An [IdentifierRenaming] decides what each name becomes,
//! and returns `None` to leave a name unchanged.
//! The walk also visits the names of global variables and the labels of blank nodes,
//! which are not [Identifier]s, through separate methods.
//!
//! A caller that only reads the names does so through the same walk
//! ([visit_identifiers](Statement::visit_identifiers)),
//! so that one walk decides where the names of a statement are.
//!
//! The walk destructures every statement and part that it visits,
//! so that a new field is a compile error until the walk decides about it.

use nemo_physical::diagnostics::Diagnostic;

use crate::model::{
    Aggregate, Atom, Attribute, BaseDirective, ColumnDeclaration, DeclareDirective,
    DefineDirective, Directive, ExportDirective, ExternDirective, Fact, Identifier,
    ImportDirective, InputDirective, Literal, Operation, OutputDirective, ParameterDirective,
    PrefixDirective, Rule, Span, Statement, Term, TermKind, TypeDirective, TypeExpression,
    TypeLabel, UseDirective, VariableKind, option_key,
};

/// The role of a name in a statement, which says what the name means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentifierRole {
    /// A name in the program's namespace, such as a predicate or a `@define`d function.
    Predicate,
    /// A value, such as a constant, a structure's label or a datatype,
    /// which means the same in every module.
    Value,
    /// A name that is matched by its spelling, like the `csv` of an import,
    /// and that is not in the program's namespace.
    Reserved,
}

/// Decides what each name that a walk visits becomes.
pub(crate) trait IdentifierRenaming {
    /// Returns what an identifier with the given role becomes, or `None` to leave it unchanged.
    ///
    /// `span` is the location of the component that contains the identifier, if it is known.
    fn identifier(
        &mut self,
        identifier: &Identifier,
        role: IdentifierRole,
        span: Option<Span>,
    ) -> Result<Option<Identifier>, Diagnostic>;

    /// Returns what a global variable's name becomes, or `None` to leave it unchanged.
    fn global(&mut self, name: &str) -> Option<String> {
        let _ = name;
        None
    }

    /// Returns what a blank node's label becomes, or `None` to leave it unchanged.
    fn blank(&mut self, label: &str) -> Option<String> {
        let _ = label;
        None
    }
}

/// A renaming written as a closure, which renames identifiers only.
impl<F> IdentifierRenaming for F
where
    F: FnMut(&Identifier, IdentifierRole, Option<Span>) -> Result<Option<Identifier>, Diagnostic>,
{
    fn identifier(
        &mut self,
        identifier: &Identifier,
        role: IdentifierRole,
        span: Option<Span>,
    ) -> Result<Option<Identifier>, Diagnostic> {
        self(identifier, role, span)
    }
}

impl Statement {
    /// Renames every name of the statement with `rename`.
    ///
    /// Returns the first error that `rename` returns.
    pub(crate) fn rename_identifiers(
        &mut self,
        rename: &mut impl IdentifierRenaming,
    ) -> Result<(), Diagnostic> {
        statement(self, rename)
    }

    /// Calls `visit` on every name of the statement, with its role.
    ///
    /// The names are those that [rename_identifiers](Self::rename_identifiers) visits.
    /// That walk renames in place, so it runs over a copy of the statement.
    pub(crate) fn visit_identifiers(&self, mut visit: impl FnMut(&Identifier, IdentifierRole)) {
        let mut look = |identifier: &Identifier,
                        role: IdentifierRole,
                        _: Option<Span>|
         -> Result<Option<Identifier>, Diagnostic> {
            visit(identifier, role);
            Ok(None)
        };

        self.clone()
            .rename_identifiers(&mut look)
            .expect("a walk that renames nothing fails nowhere");
    }

    /// Calls `visit` on every predicate that the statement names.
    pub(crate) fn visit_predicates(&self, mut visit: impl FnMut(&Identifier)) {
        // A fact names one predicate, and the walk would copy its terms to find no other.
        if let Statement::Fact(fact) = self {
            visit(&fact.predicate);
            return;
        }

        self.visit_identifiers(|identifier, role| {
            if role == IdentifierRole::Predicate {
                visit(identifier);
            }
        });
    }
}

impl Term {
    /// Renames every name inside the term with `rename`.
    ///
    /// Returns the first error that `rename` returns.
    pub(crate) fn rename_identifiers(
        &mut self,
        rename: &mut impl IdentifierRenaming,
    ) -> Result<(), Diagnostic> {
        term(self, rename)
    }
}

/// Renames every name of a statement.
fn statement(
    statement: &mut Statement,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    match statement {
        // The labels of named arguments are column names, which are not renamed.
        Statement::Fact(Fact {
            predicate,
            terms,
            labels: _,
            span,
        }) => {
            set(predicate, rename, IdentifierRole::Predicate, *span)?;
            for argument in terms {
                term(argument, rename)?;
            }

            Ok(())
        }
        Statement::Rule(rule) => self::rule(rule, rename),
        Statement::Directive(directive) => self::directive(directive, rename),
    }
}

/// Renames one identifier in place, and leaves it unchanged if the renaming returns `None`.
fn set(
    identifier: &mut Identifier,
    rename: &mut impl IdentifierRenaming,
    role: IdentifierRole,
    span: Option<Span>,
) -> Result<(), Diagnostic> {
    if let Some(renamed) = rename.identifier(identifier, role, span)? {
        *identifier = renamed;
    }

    Ok(())
}

/// Renames the names of a rule.
fn rule(rule: &mut Rule, rename: &mut impl IdentifierRenaming) -> Result<(), Diagnostic> {
    let Rule {
        attributes,
        head,
        body,
        span: _,
    } = rule;
    for attribute in attributes {
        self::attribute(attribute, rename)?;
    }

    for head in head {
        atom(head, rename)?;
    }

    for literal in body {
        match literal {
            Literal::Positive(body) | Literal::Negative(body) => atom(body, rename)?,
            Literal::Operation(constraint) => operation(constraint, rename)?,
        }
    }

    Ok(())
}

/// Renames the names of a rule's attribute.
///
/// An attribute's name, like `name` in `#[name("…")]`, is a keyword of the language,
/// so it is [reserved](IdentifierRole::Reserved).
/// Its arguments are terms like any other.
fn attribute(
    attribute: &mut Attribute,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    let Attribute {
        name,
        arguments,
        span,
    } = attribute;
    set(name, rename, IdentifierRole::Reserved, *span)?;
    for argument in arguments {
        term(argument, rename)?;
    }

    Ok(())
}

/// Renames the names of an atom: its predicate, then the names inside its arguments.
///
/// The labels of named arguments are column names, which are not renamed.
fn atom(atom: &mut Atom, rename: &mut impl IdentifierRenaming) -> Result<(), Diagnostic> {
    let Atom {
        predicate,
        terms,
        labels: _,
        span,
    } = atom;
    set(predicate, rename, IdentifierRole::Predicate, *span)?;
    for argument in terms {
        term(argument, rename)?;
    }

    Ok(())
}

/// Renames the names inside a term.
fn term(term: &mut Term, rename: &mut impl IdentifierRenaming) -> Result<(), Diagnostic> {
    let span = term.span;
    match &mut term.kind {
        TermKind::Constant(name) => set(name, rename, IdentifierRole::Value, span)?,
        TermKind::RdfLiteral { datatype, .. } => {
            set(datatype, rename, IdentifierRole::Value, span)?
        }

        // A function term is a labeled tuple, which is a value.
        // A call of a `@define`d function is written the same way,
        // and distinguishing the two needs the defines, which this walk does not know.
        // The labels of named arguments are column names, which are not renamed.
        TermKind::Function {
            name,
            arguments,
            labels: _,
        } => {
            set(name, rename, IdentifierRole::Value, span)?;
            for argument in arguments {
                self::term(argument, rename)?;
            }
        }
        TermKind::Tuple(elements) => {
            for element in elements {
                self::term(element, rename)?;
            }
        }
        TermKind::Map { label, pairs } => {
            if let Some(label) = label {
                set(label, rename, IdentifierRole::Value, span)?;
            }

            for (key, value) in pairs {
                self::term(key, rename)?;
                self::term(value, rename)?;
            }
        }
        TermKind::Operation(applied) => operation(applied, rename)?,
        TermKind::Aggregate(applied) => aggregate(applied, rename)?,
        TermKind::Variable(variable) => {
            if variable.kind == VariableKind::Global
                && let Some(renamed) = rename.global(&variable.name)
            {
                variable.name = renamed;
            }
        }
        TermKind::BlankNode(label) => {
            if let Some(renamed) = rename.blank(label) {
                *label = renamed;
            }
        }
        TermKind::String(_)
        | TermKind::LanguageString { .. }
        | TermKind::Boolean(_)
        | TermKind::Number(_) => {}
    }

    Ok(())
}

/// Renames the names inside an operation's arguments.
fn operation(
    operation: &mut Operation,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    let Operation {
        operator: _,
        arguments,
        span: _,
    } = operation;
    for argument in arguments {
        term(argument, rename)?;
    }

    Ok(())
}

/// Renames the names inside an aggregate's input and value,
/// and the names of the global variables in its scope.
fn aggregate(
    aggregate: &mut Aggregate,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    let Aggregate {
        kind: _,
        input,
        value,
        scope,
        legacy_list: _,
        span: _,
    } = aggregate;
    if let Some(input) = input {
        term(input, rename)?;
    }
    if let Some(value) = value {
        term(value, rename)?;
    }

    for variable in scope {
        if variable.kind == VariableKind::Global
            && let Some(renamed) = rename.global(&variable.name)
        {
            variable.name = renamed;
        }
    }

    Ok(())
}

/// Renames the names of a directive.
///
/// A directive's format name and option keys are matched by their spelling,
/// and are not resolved as program names.
/// So the format is visited as [reserved](IdentifierRole::Reserved),
/// and the keys are not visited at all.
/// The keywords in an option's value are reserved too (see [option]).
fn directive(
    directive: &mut Directive,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    match directive {
        Directive::Import(ImportDirective {
            predicate,
            variables: _,
            format,
            options,
            guards,
            bindings,
            conditions,
            span,
        }) => {
            set(predicate, rename, IdentifierRole::Predicate, *span)?;
            set(format, rename, IdentifierRole::Reserved, *span)?;

            // An option's key is matched by its spelling and is not a program name.
            // Only its value can contain one.
            for (key, value) in options {
                option(key, value, rename)?;
            }

            for (_, value) in guards {
                term(value, rename)?;
            }

            for binding in bindings {
                atom(binding, rename)?;
            }

            for condition in conditions {
                operation(condition, rename)?;
            }
        }
        Directive::Export(ExportDirective {
            predicate,
            format,
            options,
            guards,
            span,
        }) => {
            set(predicate, rename, IdentifierRole::Predicate, *span)?;
            set(format, rename, IdentifierRole::Reserved, *span)?;
            for (key, value) in options {
                option(key, value, rename)?;
            }

            for (_, value) in guards {
                term(value, rename)?;
            }
        }
        Directive::Output(OutputDirective { predicates, span }) => {
            for predicate in predicates {
                set(predicate, rename, IdentifierRole::Predicate, *span)?;
            }
        }
        Directive::Declare(DeclareDirective {
            predicate,
            columns,
            span,
        }) => {
            set(predicate, rename, IdentifierRole::Predicate, *span)?;
            for column in columns {
                self::column(column, rename)?;
            }
        }
        // The label of the declared type and every name inside it are values,
        // which `datatype` renames.
        Directive::Type(TypeDirective {
            definition,
            span: _,
        }) => datatype(definition, rename)?,
        Directive::Input(InputDirective {
            predicate,
            columns,
            span,
        }) => {
            set(predicate, rename, IdentifierRole::Predicate, *span)?;
            for column in columns.iter_mut().flatten() {
                self::column(column, rename)?;
            }
        }
        // The parameters are universal variables of the body, which are not renamed.
        Directive::Define(DefineDirective {
            name,
            parameters: _,
            body,
            span,
        }) => {
            set(name, rename, IdentifierRole::Predicate, *span)?;
            term(body, rename)?;
        }
        Directive::Extern(ExternDirective {
            name,
            parameters,
            result,
            span,
        }) => {
            set(name, rename, IdentifierRole::Predicate, *span)?;
            for parameter in parameters {
                datatype(parameter, rename)?;
            }

            datatype(result, rename)?;
        }
        Directive::Parameter(ParameterDirective {
            variable,
            datatype,
            value,
            span: _,
        }) => {
            if let Some(renamed) = rename.global(&variable.name) {
                variable.name = renamed;
            }
            if let Some(datatype) = datatype {
                self::datatype(datatype, rename)?;
            }
            if let Some(value) = value {
                term(value, rename)?;
            }
        }

        // `@base` and `@prefix` name IRIs and prefixes, not program names.
        Directive::Base(BaseDirective { iri: _, span: _ })
        | Directive::Prefix(PrefixDirective {
            prefix: _,
            iri: _,
            span: _,
        }) => {}

        // A `@use` names a module and an alias, which are not program names.
        // Its bindings and values are not renamed here, since a binding may name an instance
        // that an earlier `@use` makes, which only the linking of the instances knows.
        Directive::Use(UseDirective {
            module: _,
            bindings: _,
            values: _,
            alias: _,
            span: _,
        }) => {}
    }

    Ok(())
}

/// Renames the names inside the type of a declared column.
///
/// The column's name is matched by its spelling, as the label of a named argument is,
/// and is not renamed.
fn column(
    column: &mut ColumnDeclaration,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    let ColumnDeclaration { name: _, datatype } = column;
    self::datatype(datatype, rename)
}

/// Renames the names inside the value of a directive's option.
///
/// The column formats of `format`, the mode of `on_error`, and the header names written bare
/// as the keys of `http_headers` are matched by their spelling,
/// so they are visited as [reserved](IdentifierRole::Reserved).
fn option(
    key: &Term,
    value: &mut Term,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    let Some(name) = option_key(key) else {
        return term(value, rename);
    };

    match (name, &mut value.kind) {
        ("format" | "on_error", TermKind::Constant(keyword)) => {
            set(keyword, rename, IdentifierRole::Reserved, value.span)
        }
        ("format", TermKind::Tuple(elements)) => {
            for element in elements {
                option(key, element, rename)?;
            }

            Ok(())
        }
        ("http_headers", TermKind::Map { label: None, pairs }) => {
            for (header, entry) in pairs {
                match &mut header.kind {
                    TermKind::Constant(header_name) => {
                        set(header_name, rename, IdentifierRole::Reserved, header.span)?
                    }
                    _ => term(header, rename)?,
                }

                term(entry, rename)?;
            }

            Ok(())
        }
        _ => term(value, rename),
    }
}

/// Renames the names inside a type expression,
/// which are the names of declared types, the labels of tuple and map types,
/// and the names of the fields of map types.
///
/// All of them are [values](IdentifierRole::Value).
fn datatype(
    datatype: &mut TypeExpression,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    match datatype {
        TypeExpression::Base(_) => {}
        TypeExpression::Named(name) => {
            set(name, rename, IdentifierRole::Value, None)?;
        }
        TypeExpression::Tuple { label, fields } => {
            type_label(label, rename)?;
            for field in fields {
                self::datatype(field, rename)?;
            }
        }
        TypeExpression::Map { label, fields } => {
            type_label(label, rename)?;
            for (name, value) in fields {
                set(name, rename, IdentifierRole::Value, None)?;
                self::datatype(value, rename)?;
            }
        }
        TypeExpression::Union(members) => {
            for member in members {
                self::datatype(member, rename)?;
            }
        }
    }

    Ok(())
}

/// Renames the label of a tuple or map type, if the label is a name.
fn type_label(
    label: &mut TypeLabel,
    rename: &mut impl IdentifierRenaming,
) -> Result<(), Diagnostic> {
    if let TypeLabel::Named(name) = label {
        set(name, rename, IdentifierRole::Value, None)?;
    }

    Ok(())
}
