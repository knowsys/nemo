//! Moving the spans of a statement from one source to another,
//! for a clone of the statement that belongs to another source than the original.
//!
//! The walk destructures every statement and part that it visits,
//! so that a new field is a compile error until the walk decides about it.

use crate::model::{
    Aggregate, Atom, Attribute, BaseDirective, DeclareDirective, DefineDirective, Directive,
    DirectiveOption, ExportDirective, ExternDirective, Fact, ImportDirective, InputDirective,
    Keyword, Literal, ModuleBlock, Operation, OptionValue, OutputDirective, ParameterDirective,
    PrefixDirective, Rule, SourceId, Span, Statement, Term, TermKind, TypeDirective, UseDirective,
};

impl Statement {
    /// Moves every span of the statement that lies in the source `from`, the spans of its parts
    /// included, to the same range of the source `to`.
    ///
    /// A span in another source stays as it is.
    pub(crate) fn move_spans(&mut self, from: SourceId, to: SourceId) {
        statement(self, &mut |span: &mut Span| {
            if span.file == from {
                span.file = to;
            }
        });
    }
}

/// Calls `visit` on a span, if there is one.
fn span(span: &mut Option<Span>, visit: &mut impl FnMut(&mut Span)) {
    if let Some(span) = span {
        visit(span);
    }
}

/// Visits the spans of a statement.
fn statement(statement: &mut Statement, visit: &mut impl FnMut(&mut Span)) {
    match statement {
        Statement::Fact(Fact {
            predicate: _,
            terms,
            labels: _,
            span: own,
        }) => {
            span(own, visit);
            for argument in terms {
                term(argument, visit);
            }
        }
        Statement::Rule(rule) => self::rule(rule, visit),
        Statement::Directive(directive) => self::directive(directive, visit),
        Statement::Module(ModuleBlock {
            name: _,
            statements,
            span: own,
        }) => {
            span(own, visit);
            for inner in statements {
                self::statement(inner, visit);
            }
        }
    }
}

/// Visits the spans of a rule.
fn rule(rule: &mut Rule, visit: &mut impl FnMut(&mut Span)) {
    let Rule {
        attributes,
        head,
        body,
        span: own,
    } = rule;
    span(own, visit);
    for Attribute {
        name: _,
        arguments,
        span: own,
    } in attributes
    {
        span(own, visit);
        for argument in arguments {
            term(argument, visit);
        }
    }

    for head in head {
        atom(head, visit);
    }

    for literal in body {
        match literal {
            Literal::Positive(body) | Literal::Negative(body) => atom(body, visit),
            Literal::Operation(constraint) => operation(constraint, visit),
        }
    }
}

/// Visits the spans of an atom.
fn atom(atom: &mut Atom, visit: &mut impl FnMut(&mut Span)) {
    let Atom {
        predicate: _,
        terms,
        labels: _,
        span: own,
    } = atom;
    span(own, visit);
    for argument in terms {
        term(argument, visit);
    }
}

/// Visits the spans of a term, and of its subterms.
fn term(term: &mut Term, visit: &mut impl FnMut(&mut Span)) {
    let Term { kind, span: own } = term;
    span(own, visit);
    match kind {
        TermKind::Function {
            name: _,
            arguments,
            labels: _,
        }
        | TermKind::Tuple(arguments) => {
            for argument in arguments {
                self::term(argument, visit);
            }
        }
        TermKind::Map { label: _, pairs } => {
            for (key, value) in pairs {
                self::term(key, visit);
                self::term(value, visit);
            }
        }
        TermKind::Operation(applied) => operation(applied, visit),
        TermKind::Aggregate(Aggregate {
            kind: _,
            input,
            value,
            scope: _,
            legacy_list: _,
            span: own,
        }) => {
            span(own, visit);
            for inner in input.iter_mut().chain(value.iter_mut()) {
                self::term(inner, visit);
            }
        }
        TermKind::Variable(_)
        | TermKind::Constant(_)
        | TermKind::BlankNode(_)
        | TermKind::String(_)
        | TermKind::LanguageString { .. }
        | TermKind::Boolean(_)
        | TermKind::Number(_)
        | TermKind::RdfLiteral { .. }
        | TermKind::Type(_) => {}
    }
}

/// Visits the spans of an operation.
fn operation(operation: &mut Operation, visit: &mut impl FnMut(&mut Span)) {
    let Operation {
        operator: _,
        arguments,
        span: own,
    } = operation;
    span(own, visit);
    for argument in arguments {
        term(argument, visit);
    }
}

/// Visits the spans of a directive.
fn directive(directive: &mut Directive, visit: &mut impl FnMut(&mut Span)) {
    match directive {
        Directive::Import(ImportDirective {
            predicate: _,
            variables: _,
            format: _,
            options,
            guards,
            bindings,
            conditions,
            checked_only: _,
            span: own,
        }) => {
            span(own, visit);
            for option in options {
                self::option(option, visit);
            }

            for (_, value) in guards {
                term(value, visit);
            }

            for binding in bindings {
                atom(binding, visit);
            }

            for condition in conditions {
                operation(condition, visit);
            }
        }
        Directive::Export(ExportDirective {
            predicate: _,
            format: _,
            options,
            guards,
            span: own,
        }) => {
            span(own, visit);
            for option in options {
                self::option(option, visit);
            }

            for (_, value) in guards {
                term(value, visit);
            }
        }
        Directive::Parameter(ParameterDirective {
            variable: _,
            datatype: _,
            value,
            span: own,
        }) => {
            span(own, visit);
            if let Some(value) = value {
                term(value, visit);
            }
        }
        Directive::Use(UseDirective {
            module: _,
            bindings: _,
            values,
            alias: _,
            span: own,
        }) => {
            span(own, visit);
            for (_, value) in values {
                term(value, visit);
            }
        }
        Directive::Define(DefineDirective {
            name: _,
            parameters: _,
            body,
            span: own,
        }) => {
            span(own, visit);
            term(body, visit);
        }
        Directive::Base(BaseDirective { iri: _, span: own })
        | Directive::Prefix(PrefixDirective {
            prefix: _,
            iri: _,
            span: own,
        })
        | Directive::Output(OutputDirective {
            predicates: _,
            span: own,
        })
        | Directive::Input(InputDirective {
            predicate: _,
            columns: _,
            span: own,
        })
        | Directive::Declare(DeclareDirective {
            predicate: _,
            columns: _,
            span: own,
        })
        | Directive::Type(TypeDirective {
            name: _,
            definition: _,
            span: own,
        })
        | Directive::Extern(ExternDirective {
            name: _,
            parameters: _,
            result: _,
            span: own,
        }) => span(own, visit),
    }
}

/// Visits the spans of a directive's option: its name's, its value's,
/// and those of the value's term or keywords.
fn option(option: &mut DirectiveOption, visit: &mut impl FnMut(&mut Span)) {
    let DirectiveOption {
        name: _,
        value,
        span: own,
    } = option;
    span(own, visit);
    match value {
        OptionValue::Term(value) => term(value, visit),
        OptionValue::Keywords {
            keywords,
            span: own,
        } => {
            span(own, visit);
            for Keyword {
                name: _,
                marked: _,
                span: own,
            } in keywords
            {
                span(own, visit);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
    };

    use crate::model::{Program, SourceId};

    /// Returns the `.rls` files under a directory, at any depth.
    fn programs_under(directory: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for entry in fs::read_dir(directory).expect("the directory is readable") {
            let path = entry.expect("the entry is readable").path();
            if path.is_dir() {
                found.extend(programs_under(&path));
            } else if path.extension().is_some_and(|extension| extension == "rls") {
                found.push(path);
            }
        }

        found
    }

    /// Statements of every kind and part that has a span, inside a block too,
    /// whether or not the corpus has them.
    const EVERY_PART: &str = "
        @base <http://e/> .
        @prefix ex: <http://e/x#> .
        @type pair = (int, string) .
        @extern geodistance(any, any) -> double .
        @define is_adult(?p) = ?p >= 18 .
        @parameter $n: int = 3 .
        @declare person(pair, int, int) .
        @import q(?x, ?y) from csv { resource: \"p.csv\", format: (int?, string), on_error: warn },
            ?g = 5 where b(?x), ?y > ?g .
        @export adult to csv { resource: f\"a{?z}.csv\" }, ?z = $n .
        #[name(\"adults\")]
        adult(?p, #sum(?a per ?b)) :- person(?p, ?a, ?b), ~old(?p), ?b = f(?a, (1, {k: ?a})) .
        fact(ex:a, \"s\"@en, 1.5, true) .
        @module m {
            @input e(int) .
            @output r .
            r(?x) :- e(?x) .
        }
        @use m { e: q, $n: 4 } as used .
        @output adult .
    ";

    /// Moving the spans of a text parsed under one source id to another gives what parsing it
    /// under the other id gives, for every program of the test corpus, its module files
    /// included.
    #[test]
    fn moved_spans_are_those_of_a_parse_under_the_other_source() {
        let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("../resources/testcases");
        let mut texts: Vec<(String, String)> = programs_under(&corpus)
            .into_iter()
            .map(|path| {
                let text = fs::read_to_string(&path).expect("the program is readable");
                (path.display().to_string(), text)
            })
            .collect();
        let (_, diagnostics) = Program::parse(EVERY_PART);
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        texts.push(("every part".to_owned(), EVERY_PART.to_owned()));
        assert!(texts.len() > 100, "the corpus is found: {}", texts.len());

        let (from, to) = (SourceId::new(3), SourceId::new(7));
        for (name, text) in texts {
            let (mut moved, _) = Program::parse_with_file(&text, from);
            for statement in &mut moved.statements {
                statement.move_spans(from, to);
            }
            let (expected, _) = Program::parse_with_file(&text, to);

            assert_eq!(
                format!("{:?}", moved.statements),
                format!("{:?}", expected.statements),
                "{name}"
            );
        }
    }

    /// A span in another source than the one moved from stays as it is.
    #[test]
    fn spans_in_another_source_stay() {
        let (mut statements, _) = Program::parse_with_file("p(1) .", SourceId::new(2));
        let before = format!("{:?}", statements.statements);
        for statement in &mut statements.statements {
            statement.move_spans(SourceId::new(1), SourceId::new(5));
        }

        assert_eq!(format!("{:?}", statements.statements), before);
    }
}
