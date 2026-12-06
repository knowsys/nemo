//! The name scope of one file, which its `@base` and `@prefix` directives declare.
//!
//! A name is resolved in the file that it is written in,
//! so the declarations of a module apply to that module alone.
//! A `@module` block inherits the scope around it, and its own declarations replace
//! inherited ones.
//! A linked program has one scope,
//! since the statements of its module instances contain resolved names.

use std::collections::{HashMap, HashSet};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{ModuleError, TranslationError},
    model::{Directive, Identifier, Span, Statement},
};

/// The name scope of one file.
#[derive(Debug, Clone, Default)]
pub(crate) struct NameScope {
    /// The base IRI that bare names are appended to, if one is declared.
    base: Option<String>,
    /// The declared prefixes, mapped to their IRIs.
    prefixes: HashMap<String, String>,
}

impl NameScope {
    /// Returns the scope that the directives among `statements` declare.
    ///
    /// The first `@base` counts,
    /// and [check_base](Self::check_base) rejects a later one with a different IRI.
    /// A later `@prefix` for the same prefix replaces an earlier one.
    pub(crate) fn of<'s>(statements: impl IntoIterator<Item = &'s Statement>) -> Self {
        let mut scope = Self::default();
        for statement in statements {
            match statement {
                Statement::Directive(Directive::Base(directive)) => {
                    scope.base.get_or_insert_with(|| directive.iri.clone());
                }
                Statement::Directive(Directive::Prefix(directive)) => {
                    scope
                        .prefixes
                        .insert(directive.prefix.clone(), directive.iri.clone());
                }
                _ => {}
            }
        }

        scope
    }

    /// Returns the scope of a `@module` block inside this scope,
    /// given the block's statements.
    ///
    /// The block's `@base` replaces the inherited one,
    /// and its `@prefix` declarations replace inherited ones of the same prefixes.
    pub(crate) fn within<'s>(&self, statements: impl IntoIterator<Item = &'s Statement>) -> Self {
        let own = Self::of(statements);
        let mut scope = self.clone();
        if own.base.is_some() {
            scope.base = own.base;
        }
        scope.prefixes.extend(own.prefixes);
        scope
    }

    /// Checks that the statements declare at most one base IRI.
    ///
    /// The same `@base` may appear again.
    ///
    /// # Errors
    ///
    /// Returns [ConflictingBase](TranslationError::ConflictingBase) at the first `@base`
    /// whose IRI differs from the first one, with a label at the first one.
    pub(crate) fn check_base<'s>(
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> Result<(), Diagnostic> {
        let mut bases = statements
            .into_iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Base(directive)) => Some(directive),
                _ => None,
            });
        let Some(first) = bases.next() else {
            return Ok(());
        };
        let Some(other) = bases.find(|base| base.iri != first.iri) else {
            return Ok(());
        };

        let mut problem = TranslationError::ConflictingBase.at(other.span);
        if let Some(span) = first.span {
            problem = problem.with_label(span, "first declared here");
        }

        Err(problem)
    }

    /// Returns the base IRI, if declared.
    pub(crate) fn base(&self) -> Option<&str> {
        self.base.as_deref()
    }

    /// Returns the declared prefixes, mapped to their IRIs.
    pub(crate) fn prefixes(&self) -> &HashMap<String, String> {
        &self.prefixes
    }

    /// Returns the absolute name that an identifier stands for in this scope,
    /// or `None` for a prefix that the scope does not declare and for a module-qualified name.
    ///
    /// A bare name is appended to the base IRI, if one is declared.
    pub(crate) fn lookup(&self, identifier: &Identifier) -> Option<String> {
        match identifier {
            Identifier::Bare(name) => Some(match &self.base {
                Some(base) => format!("{base}{name}"),
                None => name.clone(),
            }),
            Identifier::Iri(iri) => Some(iri.clone()),
            Identifier::Prefixed { prefix, name } => {
                self.prefixes.get(prefix).map(|iri| format!("{iri}{name}"))
            }
            Identifier::Qualified { .. } => None,
        }
    }

    /// Returns the absolute name that an identifier stands for in this scope,
    /// as [lookup](Self::lookup) does.
    ///
    /// Fails for a prefix that the scope does not declare, and for a module-qualified name,
    /// with a diagnostic at `span`.
    pub(crate) fn resolve(
        &self,
        identifier: &Identifier,
        span: Option<Span>,
    ) -> Result<String, Diagnostic> {
        self.lookup(identifier).ok_or_else(|| match identifier {
            Identifier::Prefixed { prefix, .. } => TranslationError::UndeclaredPrefix {
                prefix: prefix.clone(),
            }
            .at(span),
            Identifier::Qualified { module, name } => ModuleError::QualifiedUnresolvable {
                module: module.clone(),
                name: name.clone(),
            }
            .at(span),
            Identifier::Bare(_) | Identifier::Iri(_) => {
                unreachable!("bare and absolute names always resolve")
            }
        })
    }

    /// Returns the predicates that statements declare `@output` or export,
    /// by resolved name, each once, in declaration order.
    ///
    /// A name that does not resolve in this scope is left out.
    pub(crate) fn declared_outputs<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> Vec<String> {
        let mut outputs: Vec<String> = Vec::new();
        for statement in statements {
            let predicates: Vec<&Identifier> = match statement {
                Statement::Directive(Directive::Output(output)) => {
                    output.predicates.iter().collect()
                }
                Statement::Directive(Directive::Export(export)) => vec![&export.predicate],
                _ => continue,
            };
            for predicate in predicates {
                if let Some(name) = self.lookup(predicate)
                    && !outputs.contains(&name)
                {
                    outputs.push(name);
                }
            }
        }

        outputs
    }

    /// Returns the resolved names of the intensional predicates among `statements`:
    /// those that their rules and facts give facts.
    ///
    /// A fact is a rule without a body, so its predicate is intensional like a rule's head.
    pub(crate) fn intensional_predicates<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> HashSet<String> {
        statements
            .into_iter()
            .flat_map(|statement| -> Vec<&Identifier> {
                match statement {
                    Statement::Rule(rule) => rule.head.iter().map(|atom| &atom.predicate).collect(),
                    Statement::Fact(fact) => vec![&fact.predicate],
                    _ => Vec::new(),
                }
            })
            .filter_map(|predicate| self.lookup(predicate))
            .collect()
    }

    /// Returns the resolved names of the extensional predicates among `statements`:
    /// those that their imports and `@input` directives give facts.
    pub(crate) fn extensional_predicates<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> HashSet<String> {
        statements
            .into_iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Import(import)) => Some(&import.predicate),
                Statement::Directive(Directive::Input(input)) => Some(&input.predicate),
                _ => None,
            })
            .filter_map(|predicate| self.lookup(predicate))
            .collect()
    }

    /// Returns the resolved names of the protected predicates of a written program,
    /// whose facts every pipeline stage keeps:
    /// - those that its statements declare `@output` or export, or, if they declare none,
    ///   its [intensional predicates](Self::intensional_predicates);
    /// - those that its statements declare `@input`, so that the rows given to one are stored
    ///   and can be read, whether or not an output needs them;
    /// - the predicates in `kept`, which the engine was told to keep.
    pub(crate) fn protected_predicates(
        &self,
        statements: &[&Statement],
        kept: &HashSet<String>,
    ) -> HashSet<String> {
        let outputs = self.declared_outputs(statements.iter().copied());
        let mut protected = if outputs.is_empty() {
            self.intensional_predicates(statements.iter().copied())
        } else {
            outputs.into_iter().collect()
        };
        let inputs = statements.iter().filter_map(|statement| match statement {
            Statement::Directive(Directive::Input(input)) => self.lookup(&input.predicate),
            _ => None,
        });
        protected.extend(inputs);
        protected.extend(kept.iter().cloned());

        protected
    }
}
