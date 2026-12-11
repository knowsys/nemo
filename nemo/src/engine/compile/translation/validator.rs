//! The validator: its stores and settings, the order in which it goes through a program's
//! statements, and what the statement kinds share: names, tables, problems and warnings.

use std::{collections::HashMap, fmt::Display, path::Path};

use nemo_physical::{
    diagnostics::{Diagnostic, Severity},
    dictionary::{Dictionary, LabelScope},
    function::{EvaluationContext, StackProgram, TestedType},
    management::{TableId, TableManager},
    trie::RowBuffer,
    value::{DataValue, ReferencedTypes, Type, ValueRef},
};

use crate::{
    analysis::{
        self, NameScope, NormalizationContext, NormalizedRule, PredicateArguments,
        StackProgramBuilder, TermResolver, VariableScope, hidden::Hidden, is_volatile,
        place_fact_arguments, terms::collect_blank_nodes,
    },
    diagnostics::TranslationError,
    engine::{
        compile::compiled::{CompiledProgram, CompiledRule, RuleSource, VariableId},
        compile::optimize::fold_constants,
        compile::order,
        compile::strata,
        compile::translation::{
            TranslationState, ValidatedProgram,
            compiler::RuleCompilation,
            exports::ResolvedExport,
            imports::{PendingImport, column_position},
            parameters::ParametersWithoutValue,
            unvalued::rewrite_unvalued,
        },
        compile::types,
        imported_rows::RowBlock,
        link::InputBinding,
        reports::{Reports, quote_built_statement},
        resources::Resources,
        sources::Sources,
        stores::Registered,
        written::WrittenProgram,
    },
    model::{
        Directive, Fact, Identifier, Operation, PrefixDirective, Rule, Span, Statement, Term,
        TypeExpression, Walk,
    },
    pipeline::{Pipeline, RevisionId, StatementId},
};

/// The stores that one validation registers and encodes in:
/// the engine's own for the engine's program, and separate ones otherwise.
pub(crate) struct ValidationStores<'a> {
    /// The table store in which the predicates get their tables.
    pub(crate) manager: &'a mut TableManager,
    /// The dictionary in which fact values are interned.
    pub(crate) dictionary: &'a mut Dictionary,
    /// The registered predicates by resolved name, each with its table
    /// and its number of columns.
    pub(crate) predicates: &'a mut HashMap<String, Registered>,
    /// The engine's sources, which know the files that the program's statements come from.
    pub(crate) sources: &'a Sources,
    /// The engine's reports, which receive the program's.
    pub(crate) reports: &'a mut Reports,
}

impl ValidationStores<'_> {
    /// Adds a diagnostic to the engine's reports.
    pub(crate) fn report(&mut self, diagnostic: Diagnostic) {
        self.reports.add(diagnostic, self.sources);
    }
}

/// The settings of one validation.
pub(crate) struct ValidationSetup<'a> {
    /// The in-memory resources registered on the engine, by name.
    ///
    /// An import of a resource with one of these names reads its bytes from here
    /// instead of the file system, and asks for no request.
    pub(crate) resources: &'a Resources,
    /// The directory against which the relative resources of the program's imports are
    /// resolved, if the engine sets one.
    pub(crate) import_directory: Option<&'a Path>,
    /// What the validation is for.
    pub(crate) purpose: ValidationPurpose<'a>,
    /// The written program that the statements were made from,
    /// in the validation of a program that is loaded.
    ///
    /// A predicate that the written program derives is kept in full,
    /// even if a transformation replaced its rules by an import.
    pub(crate) written: Option<&'a WrittenProgram>,
    /// The predicates of the written program that every transformation kept whole,
    /// each with its number of columns, in the validation of a program that is loaded.
    ///
    /// The validation registers those that the statements do not, after the statements.
    /// The transformations removed every statement that gives such a predicate facts,
    /// as constant folding removes a rule that never fires,
    /// so the predicate has no facts, and is kept in full as an empty table.
    pub(crate) whole: &'a [(String, usize)],
    /// The inputs of modules that the program's own `@use`s bind,
    /// in the validation of a written program and in a check.
    ///
    /// The validation checks that each bound predicate fits its input:
    /// its number of arguments, and the types of the values it may hold.
    pub(crate) bindings: &'a [InputBinding],
    /// The `@prefix` directives of the file and the blocks around the program, innermost last,
    /// in the check of a `@module` block as a program of its own, which reads none of them.
    pub(crate) prefixes_around: &'a [PrefixDirective],
    /// The column types with which the loaded program was analyzed, by predicate,
    /// in the validation of a written program that changes the loaded one.
    ///
    /// They are given for the predicates that the loaded program stores with every column.
    /// An error about a change can then say which types the change widened.
    pub(crate) previous_types: Option<&'a HashMap<String, Vec<Type>>>,
    /// The evaluation context of ground expressions, such as the instant that their `NOW()`
    /// returns.
    pub(crate) context: EvaluationContext,
    /// The rows given through [add_rows](crate::engine::Engine::add_rows) before the
    /// program was set, whose predicates the validation registers after the statements.
    ///
    /// A check, which looks at the program on its own, leaves them out.
    pub(crate) imported: &'a [RowBlock],
}

/// What a validation is for, which decides what happens to the problems that it finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidationPurpose<'a> {
    /// The validation of a written program before the transformations run over it.
    ///
    /// Every problem is reported, and the validation goes on.
    Validate,
    /// The validation of the program that the transformations made from a written program
    /// that passed its [validation](Self::Validate), whose data is then stored.
    ///
    /// A problem of the program with its data is reported, and the validation goes on
    /// (see [report_data_problem](Validator::report_data_problem)).
    /// Any other error is a bug of the transformations or of the validation, and panics,
    /// unless a problem with the data was reported before it
    /// (see [report_or_fail](Validator::report_or_fail)).
    /// A warning was already reported for the written program, and is dropped.
    Load {
        /// The names of the transformations that changed the program.
        transformations: &'a [&'static str],
    },
    /// The validation of the program that the transformations made from a program that the
    /// engine wrote to answer a node query, whose data is then stored for the query's run.
    ///
    /// It goes as for [Load](Self::Load), except that an error is returned as an internal
    /// error: the query program had no validation of its own, and the query leaves the engine
    /// as it was whatever happens, so its writer's bug need not end the process.
    Query {
        /// The names of the transformations that changed the program.
        transformations: &'a [&'static str],
    },
    /// A check.
    ///
    /// Every problem is reported, and the validation goes on.
    Check,
}

/// Returns the names of transformations for a message, as in `` `sparql`, `filter` ``.
fn transformation_names(transformations: &[&str]) -> String {
    let names: Vec<String> = transformations
        .iter()
        .map(|transformation| format!("`{transformation}`"))
        .collect();
    names.join(", ")
}

/// The name of the label scope in which a program's blank nodes are nulls.
///
/// In this scope, `_:a` names the same null in every statement and revision of the program.
pub(super) const PROGRAM_BLANK_NODES: &str = "program";

/// The rules of one translation as they are compiled,
/// with what the reports and the type analysis need of each rule.
///
/// The other fields match [rules](Self::rules) by index.
#[derive(Default)]
struct CompiledRules {
    /// The rules, in statement order.
    rules: Vec<CompiledRule>,
    /// The source of each rule.
    sources: Vec<RuleSource>,
}

impl CompiledRules {
    /// Adds a rule with its source.
    fn push(&mut self, rule: CompiledRule, source: RuleSource) {
        self.rules.push(rule);
        self.sources.push(source);
    }

    /// Returns what the type analysis needs of each rule.
    fn source_info(&self) -> Vec<types::RuleSourceInfo<'_>> {
        self.sources
            .iter()
            .map(|source| types::RuleSourceInfo {
                span: source.span,
                names: &source.names,
            })
            .collect()
    }
}

/// The fetch rule of an import with atoms in its `where` clause.
pub(super) struct FetchRule {
    /// The rule index reserved for the rule.
    pub(super) index: usize,
    /// The rule.
    pub(super) rule: CompiledRule,
    /// The written name of each rule column, or `None` for a column without one.
    pub(super) names: Vec<Option<String>>,
}

/// The validator of a program's statements, which checks them, resolves names,
/// registers tables, encodes facts, resolves imports and exports, and compiles rules.
///
/// It reads no data. An [InputReader](super::InputReader) takes over from it to read the
/// program's input.
pub(crate) struct Validator<'a> {
    /// The stores that the validation registers and encodes in.
    pub(crate) stores: ValidationStores<'a>,
    /// The settings of the validation.
    pub(crate) setup: ValidationSetup<'a>,
    /// What the program's statements declare, and what earlier validations established,
    /// which [finish](Self::finish) returns.
    pub(crate) state: TranslationState,
    /// The parameters that the validation has no value for,
    /// which [resolve_parameters](Self::resolve_parameters) records.
    pub(super) unvalued: ParametersWithoutValue,
    /// The rows of the facts per table, encoded by the dictionary.
    pub(super) facts: HashMap<TableId, RowBuffer>,
    /// The import directives, which are executed once every arity is known.
    pub(super) imports: Vec<PendingImport>,
    /// The resolved export directives.
    ///
    /// The checks that need every predicate's arity run after all statements are translated.
    pub(super) exports: Vec<ResolvedExport>,
    /// The label scope of the program's blank nodes, in which each label names one null.
    ///
    /// It is created before any term is evaluated, and kept across translations.
    program_blanks: LabelScope,
    /// The fetch rules of the imports with atoms in their `where` clauses,
    /// which are compiled when the imports are executed.
    pub(super) fetch_rules: Vec<FetchRule>,
    /// Per statement, whether its data is already stored, or empty for a first load.
    ///
    /// A *preloaded* fact adds no rows, and a preloaded import reads nothing,
    /// but everything that they declare is still compiled.
    preloaded: Vec<bool>,
    /// The [previous types](ValidationSetup::previous_types) by this validation's tables,
    /// which are found before the type analysis.
    previous_types: Option<HashMap<TableId, Vec<Type>>>,
    /// The `@use`s that bind an input to a predicate with another number of arguments,
    /// whose copies of the module are not translated.
    pub(super) unfit_copies: Vec<Span>,
    /// Whether the validation of a program that is loaded reported a problem with the
    /// program's data (see [report_data_problem](Self::report_data_problem)).
    data_refused: bool,
}

impl<'a> Validator<'a> {
    /// Creates a validator over the given stores, with the given setup.
    ///
    /// `state` contains what earlier validations established, and is empty for a first load.
    /// `preloaded` marks the statements whose data is already stored.
    pub(crate) fn new(
        stores: ValidationStores<'a>,
        setup: ValidationSetup<'a>,
        state: TranslationState,
        preloaded: Vec<bool>,
    ) -> Self {
        let program_blanks = stores.dictionary.shared_label_scope(PROGRAM_BLANK_NODES);

        Self {
            stores,
            setup,
            state,
            unvalued: ParametersWithoutValue::default(),
            facts: HashMap::new(),
            imports: Vec::new(),
            exports: Vec::new(),
            program_blanks,
            fetch_rules: Vec::new(),
            preloaded,
            previous_types: None,
            unfit_copies: Vec::new(),
            data_refused: false,
        }
    }

    /// Returns whether a statement's data is already stored.
    pub(super) fn is_preloaded(&self, index: usize) -> bool {
        self.preloaded.get(index).copied().unwrap_or(false)
    }

    /// Returns whether the validation is a check, which looks at a program on its own.
    pub(super) fn is_check(&self) -> bool {
        self.setup.purpose == ValidationPurpose::Check
    }

    /// Returns whether the validation is that of a program that the transformations made,
    /// whose data is then stored.
    fn is_staged(&self) -> bool {
        matches!(
            self.setup.purpose,
            ValidationPurpose::Load { .. } | ValidationPurpose::Query { .. }
        )
    }

    /// Handles a problem with the program's statements according to the purpose.
    ///
    /// A check and the validation of a written program report the problem and continue,
    /// and the validation of a query program returns it as an internal error.
    /// The validation of a program that is loaded returns it if a problem with the program's
    /// data was reported before, since a statement or a block of rows that was refused for its
    /// data can cause it. The loading then fails with the problems with the data alone.
    ///
    /// # Panics
    ///
    /// Panics in the validation of a program that is loaded, whose written program passed,
    /// if no problem with the program's data was reported.
    pub(super) fn report_or_fail(&mut self, problem: Diagnostic) -> Result<(), Diagnostic> {
        match self.setup.purpose {
            ValidationPurpose::Check | ValidationPurpose::Validate => {
                self.stores.report(problem);
                Ok(())
            }
            ValidationPurpose::Load { .. } if self.data_refused => Err(problem),
            ValidationPurpose::Query { transformations } => Err(Diagnostic::internal(format!(
                "translation refuses the program of a node query, as the transformations [{}] \
                 wrote it: {problem}",
                transformation_names(transformations)
            ))),
            ValidationPurpose::Load {
                transformations: [],
            } => {
                panic!("translation refuses a program that passed as it was written: {problem}")
            }
            ValidationPurpose::Load { transformations } => {
                panic!(
                    "the transformations {} wrote a program that translation refuses, \
                     though its written program passed: {problem}",
                    transformation_names(transformations)
                )
            }
        }
    }

    /// Handles a problem of the program with its data:
    /// a stored value that a new declaration excludes, a block of rows given through
    /// [add_rows](crate::engine::Engine::add_rows) that the program refuses,
    /// or a problem of a statement that calls a nondeterministic function,
    /// whose value every validation computes anew.
    ///
    /// The validation of a query program returns the problem.
    /// Every other validation reports it and goes on.
    pub(crate) fn report_data_problem(&mut self, problem: Diagnostic) -> Result<(), Diagnostic> {
        match self.setup.purpose {
            ValidationPurpose::Query { .. } => Err(problem),
            ValidationPurpose::Load { .. } => {
                self.data_refused = true;
                self.stores.report(problem);
                Ok(())
            }
            ValidationPurpose::Check | ValidationPurpose::Validate => {
                self.stores.report(problem);
                Ok(())
            }
        }
    }

    /// Returns a problem about a statement with what places it in the program beyond its own
    /// labels: the module instance that the statement belongs to,
    /// and the statement itself if it was built in code.
    ///
    /// `span` is the statement's span, and `statement` writes its text.
    pub(crate) fn about_statement(
        &self,
        problem: Diagnostic,
        span: Option<Span>,
        statement: &dyn Display,
    ) -> Diagnostic {
        let problem = self.stores.sources.label_instances(problem, span);
        quote_built_statement(problem, span, statement)
    }

    /// Reports a warning about the program's statements,
    /// except in the validation of a program that the transformations made,
    /// since the warnings about its written program were already reported,
    /// or are no concern of the user for a query program.
    pub(super) fn warn(&mut self, warning: Diagnostic) {
        if !self.is_staged() {
            self.stores.report(warning);
        }
    }

    /// Validates a revision of a program's pipeline: checks its statements, resolves them,
    /// and compiles its rules.
    ///
    /// The validation creates the nulls of blank nodes, and reads the names, parameters and
    /// declarations.
    /// It then collects the facts as rows, compiles the rules, resolves the imports and the
    /// exports, and analyzes the compiled program.
    /// It registers the predicates that the statements use, and reads no data.
    ///
    /// The validation may have no value for some parameters,
    /// and validates the statements that read them as for any value (see [rewrite_unvalued]).
    pub(crate) fn validate(
        &mut self,
        pipeline: &Pipeline,
        revision: RevisionId,
    ) -> Result<Box<ValidatedProgram>, Diagnostic> {
        let ids = pipeline.revision_statements(revision);
        let statements: Vec<&Statement> = pipeline
            .statements(revision)
            .map(|(_, statement)| statement)
            .collect();
        self.namespace(&statements)?;

        let unvalued = std::mem::take(&mut self.unvalued);
        if unvalued.is_empty() {
            return self.validate_statements(pipeline, &statements, ids);
        }

        let written = pipeline
            .statements(revision)
            .map(|(id, statement)| (id, statement.clone()))
            .collect();
        let (ids, rewritten): (Vec<_>, Vec<_>) =
            rewrite_unvalued(written, &unvalued).into_iter().unzip();
        let statements: Vec<&Statement> = rewritten.iter().collect();
        self.validate_statements(pipeline, &statements, &ids)
    }

    /// Validates the statements of a program whose names are read
    /// (see [validate](Self::validate)).
    ///
    /// `ids` are the ids of the statements in `pipeline`,
    /// whose statement of an id is the one that a problem quotes.
    fn validate_statements(
        &mut self,
        pipeline: &Pipeline,
        statements: &[&Statement],
        ids: &[StatementId],
    ) -> Result<Box<ValidatedProgram>, Diagnostic> {
        assert_eq!(
            statements.len(),
            ids.len(),
            "statements and their pipeline ids must align"
        );

        self.check_binding_arities(statements)?;
        self.declaration_directives(statements)?;
        let compiled = self.translate_statements(pipeline, statements, ids)?;

        // The predicates of the rows given through `add_rows` are registered as those of the
        // program's facts are.
        for block in self.setup.imported {
            if let Err(problem) = self.register_imported_rows(block) {
                self.report_data_problem(problem)?;
            }
        }
        for (name, arity) in self.setup.whole {
            if !self.stores.predicates.contains_key(name) {
                self.table_named(name.clone(), *arity, None)?;
            }
        }

        // Imports are resolved last, when every predicate's arity is known,
        // and so are the export checks that need an arity.
        let imports = self.resolve_imports(statements)?;
        self.open_unsized(&imports);
        self.validate_exports()?;
        let compiled = self.finish_program(pipeline, compiled)?;

        Ok(Box::new(ValidatedProgram {
            compiled,
            imports,
            exports: std::mem::take(&mut self.exports),
        }))
    }

    /// Creates the nulls of the blank nodes,
    /// and reads the prefixes, the base, the arguments of the predicates, the parameters,
    /// and the `@type` definitions before anything is resolved, typed, or evaluated.
    ///
    /// So a name may be used before its declaration,
    /// and `@type` definitions may refer to each other in any order.
    fn namespace(&mut self, statements: &[&Statement]) -> Result<(), Diagnostic> {
        // Blank nodes get their nulls first, so that every occurrence of a label maps to the
        // same null.
        self.create_blank_nodes(statements);

        for problem in NameScope::base_and_prefix_conflicts(statements.iter().copied()) {
            self.report_or_fail(problem)?;
        }

        self.state.scope = NameScope::of(statements.iter().copied())
            .with_prefixes_around(self.setup.prefixes_around.to_vec());
        let scope = &self.state.scope;
        self.state.arguments =
            PredicateArguments::of(statements.iter().copied(), |name| scope.lookup(name));
        let parameters: Vec<_> = statements
            .iter()
            .filter_map(|&statement| match statement {
                Statement::Directive(Directive::Parameter(parameter)) => Some(parameter),
                _ => None,
            })
            .collect();

        // `@type` definitions come before anything typed or evaluated,
        // since parameters, declarations, and facts are all checked
        // against them.
        let mut recorded = Vec::new();
        for &statement in statements {
            if let Statement::Directive(Directive::Type(directive)) = statement {
                match self.type_directive(directive) {
                    Ok(()) => recorded.push(directive),
                    Err(problem) => self.report_or_fail(problem)?,
                }
            }
        }

        // A second loop translates every recorded definition once, so a bad field
        // is reported at its own directive however the definitions are
        // ordered.
        self.create_type_names();
        for directive in recorded {
            if let Err(problem) = self.define_type_name(directive) {
                self.report_or_fail(problem)?;
            }
        }

        self.resolve_parameters(parameters)
    }

    /// Reads the column declarations and the inputs before the statements are translated,
    /// which follows [namespace](Self::namespace).
    ///
    /// A declaration that arrives after data, in a program that replaces the engine's,
    /// is checked against what the tables already contain,
    /// since the facts that it would have rejected are already stored.
    fn declaration_directives(&mut self, statements: &[&Statement]) -> Result<(), Diagnostic> {
        let mut fresh = Vec::new();
        for (index, &statement) in statements.iter().enumerate() {
            let preloaded = self.is_preloaded(index);
            let outcome = match statement {
                Statement::Directive(Directive::Declare(declare)) => {
                    self.declare_directive(declare).map(|name| {
                        if !preloaded {
                            fresh.push((name, declare.span));
                        }
                    })
                }
                Statement::Directive(Directive::Input(input)) => {
                    self.input_directive(input).map(|name| {
                        if let Some(name) = name
                            && !preloaded
                        {
                            fresh.push((name, input.span));
                        }
                    })
                }
                _ => Ok(()),
            };
            if let Err(problem) = outcome {
                self.report_or_fail(problem)?;
            }
        }

        // Stored values exist only in the translation of a program that is loaded,
        // whose problems with them are errors of the loading method.
        for (name, span) in fresh {
            if let Err(problem) = self.check_declaration_against_store(&name, span) {
                self.report_data_problem(problem)?;
            }
        }

        Ok(())
    }

    /// Translates the statements one by one, and returns the compiled rules.
    ///
    /// The facts are collected as rows, the rules are compiled, and the directives take effect.
    fn translate_statements(
        &mut self,
        pipeline: &Pipeline,
        statements: &[&Statement],
        ids: &[StatementId],
    ) -> Result<CompiledRules, Diagnostic> {
        let mut compiled = CompiledRules::default();
        for (index, &statement) in statements.iter().enumerate() {
            // A copy of a module over a predicate of another arity than its input would only
            // repeat the error at its `@use`.
            if self
                .unfit_copies
                .iter()
                .any(|&used| self.in_copy(statement.span(), Some(used)))
            {
                continue;
            }

            let mark = self.stores.reports.mark();
            let outcome = match statement {
                // A preloaded fact's rows and seeds are already stored.
                Statement::Fact(_) if self.is_preloaded(index) => Ok(()),
                Statement::Fact(fact) => self.fact(fact),
                Statement::Rule(rule) => self.rule(rule).map(|(rule_compiled, names)| {
                    let source = RuleSource {
                        text: rule.to_string(),
                        statement: ids[index],
                        names,
                        span: rule.span,
                    };
                    compiled.push(rule_compiled, source);
                }),
                Statement::Directive(directive) => {
                    // An import with atoms in its `where` clause is a rule of the program,
                    // its fetch rule, which is compiled when the imports are executed.
                    // A placeholder keeps its position among the rules,
                    // so that rule indices follow statement order.
                    if let Directive::Import(import) = directive
                        && !import.bindings.is_empty()
                    {
                        let source = RuleSource {
                            text: import.to_string(),
                            statement: ids[index],
                            names: Vec::new(),
                            span: import.span,
                        };
                        compiled.push(CompiledRule::inert(), source);
                    }

                    self.directive(directive, index, compiled.rules.len())
                }
                // Linking removed the blocks, and the loading methods refuse a program that
                // was not linked.
                Statement::Module(_) => Ok(()),
            };

            // What the statement's translation reported is about the statement,
            // and so, in a module instance, about that instance.
            // A statement built in code is quoted, since no label can point at it.
            let stated = pipeline.statement(ids[index]);
            let span = stated.span();
            let (reports, sources) = (&mut *self.stores.reports, self.stores.sources);
            reports.label_instances_since(mark, span, sources);
            reports.quote_built_statement_since(mark, span, stated);
            if let Err(problem) = outcome {
                let problem = self.about_statement(problem, span, stated);

                // A statement that calls a nondeterministic function is evaluated anew by
                // every validation. So this validation may find a problem in a value that the
                // written program's validation did not compute,
                // which is no bug of a transformation.
                if self.is_staged() && is_volatile(statement) {
                    self.report_data_problem(problem)?;
                } else {
                    self.report_or_fail(problem)?;
                }
            }
        }

        Ok(compiled)
    }

    /// Completes the compiled program after the imports were executed.
    ///
    /// It chooses the join orders, folds the constant conditions, runs the type analysis,
    /// puts the fetch rules at their reserved indices, and computes the strata.
    fn finish_program(
        &mut self,
        pipeline: &Pipeline,
        mut compiled: CompiledRules,
    ) -> Result<CompiledProgram, Diagnostic> {
        order::choose(&mut compiled.rules);
        for report in fold_constants(&mut compiled.rules, &compiled.sources) {
            self.warn(report);
        }

        // The type analysis computes the column types to a fixpoint, and then its proofs:
        // warnings for rules that cannot fire, and errors for contradicted declarations.
        // The fetch rules take no part, since an import's columns start with every type
        // that an endpoint may return.
        self.previous_types = self
            .setup
            .previous_types
            .map(|previous| self.previous_by_table(previous));
        let types::Analysis {
            types,
            rule_columns,
            findings,
        } = types::analyze(
            &compiled.rules,
            &compiled.source_info(),
            &self.analysis_inputs(),
        );

        // A predicate that does not fit the input it is bound to is reported at its `@use`,
        // and what it causes in the module's copy is not reported again.
        let unfit = self.check_binding_types(&types)?;
        for types::TypeFinding { rule, diagnostic } in findings {
            let problem = match rule {
                Some(rule) => {
                    let stated = pipeline.statement(compiled.sources[rule].statement);
                    if unfit
                        .iter()
                        .any(|&at| self.in_copy(stated.span(), Some(at)))
                    {
                        continue;
                    }
                    self.about_statement(diagnostic, stated.span(), stated)
                }
                None => diagnostic,
            };
            if problem.severity() == Severity::Error {
                self.report_or_fail(problem)?;
            } else {
                self.warn(problem);
            }
        }

        // The fetch rules take their reserved indices before the strata are computed,
        // since an import whose `where` clause reads a derived predicate
        // depends on that predicate's rules, like any rule that reads it.
        for fetch in std::mem::take(&mut self.fetch_rules) {
            compiled.rules[fetch.index] = fetch.rule;
            compiled.sources[fetch.index].names = fetch.names;
        }
        let strata = match strata::stratify(&compiled.rules, &compiled.sources) {
            Ok(strata) => strata,
            Err(problems) => {
                for problem in problems {
                    self.report_or_fail(problem)?;
                }

                Vec::new()
            }
        };

        Ok(CompiledProgram {
            rules: compiled.rules,
            sources: compiled.sources,
            strata,
            exports: self
                .exports
                .iter()
                .map(|export| export.spec.clone())
                .collect(),
            types,
            rule_columns,
        })
    }

    /// Returns what the type analysis reads besides the rules, as the translation has it now.
    pub(super) fn analysis_inputs(&self) -> types::AnalysisInputs<'_> {
        types::AnalysisInputs {
            predicates: self.stores.predicates,
            seeds: &self.state.seeds,
            declared: types::Declared {
                predicates: &self.state.declarations,
                referenced: &self.state.referenced_types,
            },
            open: &self.state.open,
            previous: self.previous_types.as_ref(),
        }
    }

    /// Returns the column types with which the loaded program was analyzed by this
    /// validation's tables.
    fn previous_by_table(
        &self,
        previous: &HashMap<String, Vec<Type>>,
    ) -> HashMap<TableId, Vec<Type>> {
        self.stores
            .predicates
            .iter()
            .filter_map(|(name, registered)| {
                let types = previous.get(name)?;
                (types.len() == registered.width).then(|| (registered.table, types.clone()))
            })
            .collect()
    }

    /// Dissolves the validator into the translation state that persists,
    /// and the collected fact rows by table.
    ///
    /// It cannot fail, so the translation state can be recovered after a failed validation
    /// too.
    pub(crate) fn finish(self) -> (TranslationState, HashMap<TableId, RowBuffer>) {
        (self.state, self.facts)
    }

    /// Handles one directive, the statement at position `index`.
    ///
    /// A directive without effect is reported as a warning rather than failing.
    /// `rule_count` is the number of rules compiled so far,
    /// including the placeholder of an import with atoms in its `where` clause.
    fn directive(
        &mut self,
        directive: &Directive,
        index: usize,
        rule_count: usize,
    ) -> Result<(), Diagnostic> {
        match directive {
            Directive::Prefix(_) | Directive::Parameter(_) => Ok(()),
            Directive::Base(_) => Ok(()),
            // The written program records the predicates that `@output` names,
            // and their names must resolve.
            Directive::Output(output) => {
                for predicate in &output.predicates {
                    self.resolve(predicate, output.span)?;
                }

                Ok(())
            }
            Directive::Import(import) => {
                // The rule index of the fetch rule of an import with atoms in its `where`
                // clause is the index of the placeholder pushed just before this call.
                let pending = self.pending_import(import, index, rule_count.saturating_sub(1))?;
                self.imports.push(pending);
                Ok(())
            }

            // Declarations, `@type` definitions and inputs took effect before the first
            // statement was translated.
            Directive::Declare(_) | Directive::Type(_) | Directive::Input(_) => Ok(()),
            Directive::Export(export) => self.export_directive(export),
            Directive::Use(_) => {
                unreachable!(
                    "linking expands every `@use`, and loading rejects an unlinked program"
                )
            }
            Directive::Define(_) | Directive::Extern(_) => {
                let keyword = match directive {
                    Directive::Define(_) => "@define",
                    _ => "@extern",
                };
                let warning = TranslationError::IgnoredDirective {
                    directive: keyword.to_owned(),
                }
                .diagnostic();
                self.warn(match directive.span() {
                    Some(span) => warning.with_label(span, "this directive has no effect"),
                    None => warning,
                });
                Ok(())
            }
        }
    }

    /// Creates a null for every blank node label that the statements mention
    /// and that has no null yet.
    fn create_blank_nodes(&mut self, statements: &[&Statement]) {
        let mut labels: Vec<&str> = Vec::new();
        for &statement in statements {
            collect_blank_nodes(statement, &mut labels);
        }

        for label in labels {
            self.stores
                .dictionary
                .labeled_null(self.program_blanks, label);
        }
    }

    /// Compiles an import's condition into a program,
    /// and returns the columns that the program reads, in input order, with the program.
    ///
    /// The condition refers to each delivered column by its
    /// [column variable](crate::engine::compile::translation::imports::column_variable),
    /// and the column's position is the variable's id.
    pub(crate) fn condition(
        &self,
        operation: &Operation,
    ) -> Result<(Vec<VariableId>, StackProgram), Diagnostic> {
        let names: HashMap<String, VariableId> = operation
            .variables()
            .into_iter()
            .filter_map(|variable| {
                let column = column_position(variable)?;
                Some((variable.name.clone(), column.index()))
            })
            .collect();

        let mut builder = StackProgramBuilder::default();
        builder.operation(self, VariableScope::Rule(&names), operation)?;
        let inputs = builder.inputs.clone();
        Ok((inputs, builder.finish(operation.span)?))
    }

    /// Calls `normalization` with what the normalization of the program's statements reads:
    /// this validator for the terms, the declarations and prefixes that it has read, and the
    /// registered source texts.
    fn with_normalization<T>(
        &self,
        normalization: impl FnOnce(&NormalizationContext<'_>) -> T,
    ) -> T {
        let text = |span: Span| self.stores.sources.span_text(span).map(str::to_owned);
        normalization(&self.state.normalization_context(self, &text))
    }

    /// Returns a rule in normal form, as [normalize](fn@crate::analysis::normalize) does.
    pub(super) fn normalize(&self, rule: &Rule) -> Result<NormalizedRule, Diagnostic> {
        self.with_normalization(|context| analysis::normalize(rule, context))
    }

    /// Returns the fact with named arguments resolved to declared positions,
    /// or `None` if the fact uses no named arguments.
    pub(super) fn positional_fact(&self, fact: &Fact) -> Result<Option<Fact>, Diagnostic> {
        self.with_normalization(|context| place_fact_arguments(fact, context))
    }

    /// Evaluates a ground term into a value, as [evaluate](crate::analysis::evaluate) does.
    pub(crate) fn evaluate(&self, term: &Term) -> Result<DataValue, Diagnostic> {
        analysis::evaluate(self, term)
    }

    /// Resolves a name against the declared prefixes and base.
    ///
    /// Fails for a prefix that is not declared, and for a module-qualified name,
    /// which linking resolves for a program that uses modules.
    pub(crate) fn resolve(
        &self,
        identifier: &Identifier,
        span: Option<Span>,
    ) -> Result<String, Diagnostic> {
        self.state.resolve_at(identifier, span)
    }

    /// Returns the table of a predicate, and registers it on first use,
    /// as [register_table](Self::register_table) does.
    pub(super) fn table(
        &mut self,
        predicate: &Identifier,
        arity: usize,
        span: Option<Span>,
    ) -> Result<TableId, Diagnostic> {
        let name = self.resolve(predicate, span)?;
        self.register_table(name, arity, span, |_| predicate.to_string())
    }

    /// Returns the table of a resolved predicate name, and registers it on first use,
    /// as [register_table](Self::register_table) does.
    pub(super) fn table_named(
        &mut self,
        name: String,
        arity: usize,
        span: Option<Span>,
    ) -> Result<TableId, Diagnostic> {
        self.register_table(name, arity, span, |name| Identifier::bare(name).to_string())
    }

    /// Returns the table of a resolved predicate name, used with `arity` arguments,
    /// and registers it on first use, with a column for each argument.
    ///
    /// A name is one predicate, so a use with another arity than an earlier one is an error.
    /// `shown` returns the name that this error shows.
    fn register_table(
        &mut self,
        name: String,
        arity: usize,
        span: Option<Span>,
        shown: impl FnOnce(&str) -> String,
    ) -> Result<TableId, Diagnostic> {
        if let Some(&Registered {
            table,
            width: registered,
        }) = self.stores.predicates.get(&name)
        {
            if registered != arity {
                return Err(TranslationError::ArityMismatch {
                    name: shown(name.as_str()),
                    arity: arity.into(),
                    registered: registered.into(),
                }
                .at(span));
            }

            return Ok(table);
        }

        let table = self.stores.manager.register(name.clone(), arity);
        self.stores.predicates.insert(
            name,
            Registered {
                table,
                width: arity,
            },
        );
        Ok(table)
    }
}

/// The validator gives terms the names of the program's scope, the values of its parameters,
/// and its `@type` definitions.
/// A blank node stands for the null that the dictionary has for its label,
/// which a program that the engine loaded before may have created.
impl TermResolver for Validator<'_> {
    fn resolve(&self, identifier: &Identifier, span: Option<Span>) -> Result<String, Diagnostic> {
        Validator::resolve(self, identifier, span)
    }

    fn parameter(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        self.global(name, span)
    }

    fn blank_node(&self, label: &str) -> DataValue {
        let id = self
            .stores
            .dictionary
            .find_labeled_null(self.program_blanks, label)
            .expect("blank node labels get their nulls before their terms translate");
        DataValue::null(id)
    }

    fn referenced_types(&self) -> &ReferencedTypes {
        &self.state.referenced_types
    }

    fn tested_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<TestedType, Diagnostic> {
        self.state.tested_type(expression, span)
    }

    fn context(&self) -> EvaluationContext {
        self.setup.context
    }
}

/// The validator compiles rules into the engine's tables.
impl RuleCompilation for Validator<'_> {
    fn resolver(&self) -> &dyn TermResolver {
        self
    }

    fn table(
        &mut self,
        predicate: &Identifier,
        arity: usize,
        span: Option<Span>,
    ) -> Result<TableId, Diagnostic> {
        Validator::table(self, predicate, arity, span)
    }

    fn unit_table(&mut self) -> Result<TableId, Diagnostic> {
        let unit = Fact::new(Identifier::Iri(Hidden::Unit.name()), vec![Term::integer(0)]);
        self.fact(&unit)?;
        Validator::table(self, &unit.predicate, 1, None)
    }

    fn warn(&mut self, warning: Diagnostic) {
        Validator::warn(self, warning);
    }

    fn representable(&mut self, value: ValueRef<'_>) -> bool {
        self.stores.dictionary.encode(value).is_some()
    }
}
