//! The name scope of one module, which its `@base` and `@prefix` directives declare.
//!
//! A name is resolved in the module that it is written in,
//! so the declarations of a module apply to that module alone.
//! A module is a file or a `@module` block,
//! and a block has the scope of its own declarations, not of the file around it.
//! The scope of a block knows the prefixes that are declared around it only to say so
//! where the block uses one of them.
//! A linked program has one scope,
//! since the statements of its module instances contain resolved names.
//!
//! A scope knows whether its program is [incomplete](crate::model::Program::incomplete),
//! so that a problem of something that a statement could give the program,
//! such as an undeclared prefix, can be marked as one of something
//! [missing](NameScope::missing).

use std::collections::{HashMap, HashSet};

use nemo_physical::{diagnostics::Diagnostic, value::IriAbbreviations};

use crate::{
    diagnostics::{self, ModuleError, TranslationError},
    model::{BaseDirective, Directive, Identifier, PrefixDirective, Span, Statement},
};

/// The name scope of one module.
#[derive(Debug, Clone, Default)]
pub(crate) struct NameScope {
    /// The base IRI that bare names are appended to, if one is declared.
    base: Option<String>,
    /// The declared prefixes, mapped to their IRIs.
    prefixes: HashMap<String, String>,
    /// The abbreviations that the base IRI and the prefixes give to IRIs.
    abbreviations: IriAbbreviations,
    /// The `@prefix` directives of the file and the blocks around a block, innermost last,
    /// which the block does not read.
    around: Vec<PrefixDirective>,
    /// Whether the scope is that of an [incomplete](crate::model::Program::incomplete)
    /// program.
    incomplete: bool,
}

impl NameScope {
    /// Returns the scope that the directives among `statements` declare.
    ///
    /// The first `@base` and the first `@prefix` for each prefix count,
    /// and a later one with a different IRI is a
    /// [conflict](Self::base_and_prefix_conflicts).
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
                        .entry(directive.prefix.clone())
                        .or_insert_with(|| directive.iri.clone());
                }
                _ => {}
            }
        }
        scope.abbreviations = scope.declared_abbreviations();

        scope
    }

    /// Returns the abbreviations that the base IRI and the prefixes give to IRIs.
    fn declared_abbreviations(&self) -> IriAbbreviations {
        IriAbbreviations::new(
            self.base.as_deref(),
            self.prefixes
                .iter()
                .map(|(prefix, iri)| (prefix.as_str(), iri.as_str())),
        )
    }

    /// Returns the scope with the `@prefix` directives of the file and the blocks around the
    /// block that it is the scope of, innermost last.
    ///
    /// The block does not read them.
    /// A name that uses one of their prefixes is as undeclared as any other,
    /// and its diagnostic shows the directive.
    pub(crate) fn with_prefixes_around(mut self, around: Vec<PrefixDirective>) -> Self {
        self.around = around;
        self
    }

    /// Returns the scope as that of an [incomplete](crate::model::Program::incomplete)
    /// program, if `incomplete` is true.
    pub(crate) fn of_incomplete_program(mut self, incomplete: bool) -> Self {
        self.incomplete = incomplete;
        self
    }

    /// Returns whether the scope is that of an incomplete program.
    pub(crate) fn is_incomplete(&self) -> bool {
        self.incomplete
    }

    /// Returns `problem`, which says that the scope's program is missing something that a
    /// statement could give it, marked as [missing](crate::diagnostics::missing) marks it.
    pub(crate) fn missing(&self, problem: Diagnostic) -> Diagnostic {
        diagnostics::missing(problem, self.incomplete)
    }

    /// Returns a problem for each `@base` and each `@prefix` among the statements whose IRI
    /// differs from that of the first `@base`, or of the first `@prefix` for the same prefix:
    /// [ConflictingBase](TranslationError::ConflictingBase) or
    /// [ConflictingPrefix](TranslationError::ConflictingPrefix) at the directive,
    /// with a label at the first declaration.
    ///
    /// The same `@base` or `@prefix` may appear again.
    pub(crate) fn base_and_prefix_conflicts<'s>(
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> Vec<Diagnostic> {
        let mut base: Option<&BaseDirective> = None;
        let mut prefixes: HashMap<&str, &PrefixDirective> = HashMap::new();
        let mut conflicts = Vec::new();
        for statement in statements {
            let (problem, first) = match statement {
                Statement::Directive(Directive::Base(directive)) => {
                    let first = *base.get_or_insert(directive);
                    if first.iri == directive.iri {
                        continue;
                    }

                    let problem = TranslationError::ConflictingBase.at(directive.span);
                    (problem, first.span)
                }
                Statement::Directive(Directive::Prefix(directive)) => {
                    let first = *prefixes
                        .entry(directive.prefix.as_str())
                        .or_insert(directive);
                    if first.iri == directive.iri {
                        continue;
                    }

                    let problem = TranslationError::ConflictingPrefix {
                        prefix: directive.prefix.clone(),
                    }
                    .at(directive.span);
                    (problem, first.span)
                }
                _ => continue,
            };

            conflicts.push(match first {
                Some(span) => problem.with_label(span, "first declared here"),
                None => problem,
            });
        }

        conflicts
    }

    /// Returns the base IRI, if declared.
    pub(crate) fn base(&self) -> Option<&str> {
        self.base.as_deref()
    }

    /// Returns the declared prefixes, mapped to their IRIs.
    pub(crate) fn prefixes(&self) -> &HashMap<String, String> {
        &self.prefixes
    }

    /// Returns the abbreviations that the base IRI and the prefixes give to IRIs.
    pub(crate) fn abbreviations(&self) -> &IriAbbreviations {
        &self.abbreviations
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

    /// Returns the key by which a type name is known:
    /// a bare name as it is written, which the base IRI does not apply to,
    /// and any other name as the absolute name that it stands for
    /// (see [lookup](Self::lookup)).
    pub(crate) fn type_name(&self, identifier: &Identifier) -> Option<String> {
        match identifier {
            Identifier::Bare(name) => Some(name.clone()),
            other => self.lookup(other),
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
            Identifier::Prefixed { prefix, .. } => self.undeclared_prefix(prefix, span),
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

    /// Returns the problem of a name at `span` that uses a prefix that the scope does not
    /// declare.
    ///
    /// If the file or a block around the scope's block declares the prefix,
    /// the problem shows the innermost such directive, and says that the block does not read it.
    pub(crate) fn undeclared_prefix(&self, prefix: &str, span: Option<Span>) -> Diagnostic {
        let problem = self.missing(
            TranslationError::UndeclaredPrefix {
                prefix: prefix.to_owned(),
            }
            .at(span),
        );
        let Some(outside) = self
            .around
            .iter()
            .rev()
            .find(|directive| directive.prefix == prefix)
        else {
            return problem;
        };

        let problem = match outside.span {
            Some(span) => problem.with_label(span, "declared here, outside the block"),
            None => problem,
        };
        problem.with_note("a `@module` block reads no `@prefix` from the file around it")
    }

    /// Returns the predicates that statements declare with `@output`,
    /// by resolved name, each once, in declaration order.
    ///
    /// A name that does not resolve in this scope is left out.
    pub(crate) fn declared_outputs<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> Vec<String> {
        self.directive_predicates(statements, |directive| match directive {
            Directive::Output(output) => output.predicates.iter().collect(),
            _ => Vec::new(),
        })
    }

    /// Returns the predicates that statements declare with `@output` or export,
    /// by resolved name, each once, in declaration order.
    ///
    /// A name that does not resolve in this scope is left out.
    pub(crate) fn outputs_and_exports<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
    ) -> Vec<String> {
        self.directive_predicates(statements, |directive| match directive {
            Directive::Output(output) => output.predicates.iter().collect(),
            Directive::Export(export) => vec![&export.predicate],
            _ => Vec::new(),
        })
    }

    /// Returns the predicates that `named` gives for the directives among `statements`,
    /// by resolved name, each once, in order.
    ///
    /// A name that does not resolve in this scope is left out.
    fn directive_predicates<'s>(
        &self,
        statements: impl IntoIterator<Item = &'s Statement>,
        named: impl Fn(&'s Directive) -> Vec<&'s Identifier>,
    ) -> Vec<String> {
        let mut predicates: Vec<String> = Vec::new();
        let mut listed: HashSet<String> = HashSet::new();
        for statement in statements {
            let Statement::Directive(directive) = statement else {
                continue;
            };
            for predicate in named(directive) {
                if let Some(name) = self.lookup(predicate)
                    && listed.insert(name.clone())
                {
                    predicates.push(name);
                }
            }
        }

        predicates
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
    /// whose facts every transformation keeps:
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
        let outputs = self.outputs_and_exports(statements.iter().copied());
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
