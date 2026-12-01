//! The validator: its stores and settings, the order in which it goes through a program's
//! statements, and what the statement kinds share: names, tables, problems and warnings.

use std::{collections::HashMap, sync::Arc};

use nemo_physical::{
    diagnostics::{Diagnostic, Severity},
    dictionary::{Dictionary, LabelScope},
    function::{EvaluationContext, StackProgram},
    management::{TableId, TableManager},
    trie::RowBuffer,
    value::{DataValue, LabelTypes, Type, ValueRef},
};

use crate::{
    analysis::{
        self, NameScope, NormalizationContext, NormalizedRule, StackProgramBuilder, TermResolver,
        VariableScope, hidden::Hidden, is_volatile, place_fact_arguments, place_rule_arguments,
        terms::collect_blank_nodes,
    },
    diagnostics::{EngineError, TraceError, TranslationError},
    engine::{
        compile::compiled::{CompiledProgram, CompiledRule, RuleSource, VariableId},
        compile::import_plan::{ImportPlan, Instability},
        compile::layout::ColumnLayout,
        compile::optimize::{ImportSurvey, fold_constants, prune_unread_columns},
        compile::order,
        compile::strata,
        compile::translation::{
            TranslationState, ValidatedProgram, Validation,
            compiler::RuleCompilation,
            exports::ResolvedExport,
            imports::{PendingImport, column_position},
            parameters::ParametersWithoutValue,
            unvalued::rewrite_unvalued,
        },
        compile::types,
        imported_rows::RowBlock,
        stores::Registered,
        written::WrittenProgram,
    },
    model::{Directive, Fact, Identifier, Operation, Rule, Span, Statement, Term, Walk},
    pipeline::{Pipeline, StatementId},
};

/// The stores that one validation registers and encodes in:
/// the engine's own for a program that is loaded, and separate ones otherwise.
pub(crate) struct ValidationStores<'a> {
    /// The table store in which the predicates get their tables.
    pub(crate) manager: &'a mut TableManager,
    /// The dictionary in which fact values are interned.
    pub(crate) dictionary: &'a mut Dictionary,
    /// The registered predicates by resolved name, each with its table
    /// and its number of columns.
    pub(crate) predicates: &'a mut HashMap<String, Registered>,
    /// The pipeline that receives the program's reports,
    /// and knows the files that its statements come from.
    pub(crate) pipeline: &'a mut Pipeline,
}

/// The settings of one validation.
pub(crate) struct ValidationSetup<'a> {
    /// The in-memory resources registered on the engine, by name.
    ///
    /// An import of a resource with one of these names reads its bytes from here
    /// instead of the file system, and asks for no request.
    pub(crate) resources: &'a HashMap<String, Arc<[u8]>>,
    /// Whether imports are stored with every column.
    ///
    /// Otherwise projection pushdown prunes the columns that no rule reads,
    /// except in a check, which plans no import.
    pub(crate) retain_imports: bool,
    /// What the validation is for.
    pub(crate) purpose: ValidationPurpose<'a>,
    /// The written program that the statements were made from,
    /// in the validation of a program that is loaded.
    ///
    /// A predicate that the written program derives is stored whole,
    /// even if a pipeline stage replaced its rules by an import.
    pub(crate) written: Option<&'a WrittenProgram>,
    /// The column types with which the loaded program was analyzed, by predicate,
    /// in the validation of a written program that changes the loaded one.
    ///
    /// They are given for the predicates that the loaded program stores with every column.
    /// An error about a change can then say which types the change widened.
    pub(crate) previous_types: Option<&'a HashMap<String, Vec<Type>>>,
    /// The evaluation context of ground expressions, such as the instant that their `NOW()`
    /// returns.
    pub(crate) context: EvaluationContext,
    /// The rows given through [import_rows](crate::engine::Engine::import_rows) before the
    /// first load, whose predicates the validation registers after the statements.
    ///
    /// A check, which looks at the program on its own, leaves them out.
    pub(crate) imported: &'a [RowBlock],
}

/// What a validation is for, which decides what happens to the problems that it finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidationPurpose<'a> {
    /// The validation of a written program before the pipeline stages run over it.
    ///
    /// The first error ends the validation, and the warnings are reported.
    Validate,
    /// The validation of the program that the pipeline stages made from a written program
    /// that passed its [validation](Self::Validate), whose data is then stored.
    ///
    /// An error is a bug of the stages or of the validation, and panics.
    /// The exception is an error in a statement that calls a nondeterministic function,
    /// since this validation evaluates the statement anew: it is returned.
    /// A warning was already reported for the written program, and is dropped.
    Load {
        /// The names of the stages that changed the program.
        stages: &'a [&'static str],
    },
    /// The validation of the program that the pipeline stages made from a program that the
    /// engine wrote to answer a node query, whose data is then stored for the query's run.
    ///
    /// It goes as for [Load](Self::Load), except that an error is returned as an internal
    /// error: the query program had no validation of its own, and the query leaves the engine
    /// as it was whatever happens, so its writer's bug need not end the process.
    Query {
        /// The names of the stages that changed the program.
        stages: &'a [&'static str],
    },
    /// A check.
    ///
    /// Every problem is reported, and the validation goes on.
    Check,
}

/// Returns the names of pipeline stages for a message, as in `` `sparql`, `filter` ``.
fn stage_names(stages: &[&str]) -> String {
    let names: Vec<String> = stages.iter().map(|stage| format!("`{stage}`")).collect();
    names.join(", ")
}

/// The name of the label scope in which a program's blank nodes are nulls.
///
/// In this scope, `_:a` names the same null in every statement and revision of the program.
const PROGRAM_BLANK_NODES: &str = "program";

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
/// It reads no data. An [InputReader] takes over from it to read the program's input.
pub(crate) struct Validator<'a> {
    /// The stores that the validation registers and encodes in.
    pub(crate) stores: ValidationStores<'a>,
    /// The settings of the validation.
    pub(crate) setup: ValidationSetup<'a>,
    /// What the program's statements declare, and what earlier validations established,
    /// which [finish](Self::finish) returns.
    pub(crate) state: TranslationState,
    /// The parameters that a check has no value for,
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

    /// Returns whether the validation is that of a program that the pipeline stages made,
    /// whose data is then stored.
    fn is_staged(&self) -> bool {
        matches!(
            self.setup.purpose,
            ValidationPurpose::Load { .. } | ValidationPurpose::Query { .. }
        )
    }

    /// Handles a problem with the program's statements according to the purpose.
    ///
    /// A check reports the problem and continues,
    /// the validation of a written program returns it as the error,
    /// and that of a query program returns it as an internal error.
    ///
    /// # Panics
    ///
    /// Panics in the validation of a program that is loaded, whose written program passed.
    pub(super) fn report_or_fail(&mut self, problem: Diagnostic) -> Result<(), Diagnostic> {
        match self.setup.purpose {
            ValidationPurpose::Check => {
                self.stores.pipeline.report(problem);
                Ok(())
            }
            ValidationPurpose::Validate => Err(problem),
            ValidationPurpose::Query { stages } => Err(Diagnostic::internal(format!(
                "translation refuses the program of a node query, as the pipeline stages [{}] \
                 wrote it: {problem}",
                stage_names(stages)
            ))),
            ValidationPurpose::Load { stages: [] } => {
                panic!("translation refuses a program that passed as it was written: {problem}")
            }
            ValidationPurpose::Load { stages } => {
                panic!(
                    "the pipeline stages {} wrote a program that translation refuses, \
                     though its written program passed: {problem}",
                    stage_names(stages)
                )
            }
        }
    }

    /// Returns a problem about a statement with what places it in the program beyond its own
    /// labels: the module instance that the statement belongs to,
    /// and the statement itself if it was built in code.
    pub(crate) fn about_statement(
        &self,
        problem: Diagnostic,
        statement: StatementId,
    ) -> Diagnostic {
        let pipeline = &*self.stores.pipeline;
        pipeline.quote_built_statement(pipeline.label_instances(problem, statement), statement)
    }

    /// Reports a warning about the program's statements,
    /// except in the validation of a program that the pipeline stages made,
    /// since the warnings about its written program were already reported,
    /// or are no concern of the user for a query program.
    pub(super) fn warn(&mut self, warning: Diagnostic) {
        if !self.is_staged() {
            self.stores.pipeline.report(warning);
        }
    }

    /// Validates a program: checks its statements, resolves them, and compiles its rules.
    ///
    /// The validation creates the nulls of blank nodes, reads the names, parameters and
    /// declarations, and computes the import plan.
    /// It then collects the facts as rows, compiles the rules, resolves the imports and the
    /// exports, and analyzes the compiled program.
    /// It registers the predicates that the statements use, and reads no data.
    ///
    /// A check has no value for some parameters, and validates the statements that read them
    /// as for any value (see [rewrite_unvalued]).
    pub(crate) fn validate(
        &mut self,
        statements: &[Statement],
        ids: &[StatementId],
    ) -> Result<Validation, Diagnostic> {
        self.namespace(statements)?;

        let unvalued = std::mem::take(&mut self.unvalued);
        if unvalued.is_empty() {
            return self.validate_statements(statements, ids);
        }

        let written = ids
            .iter()
            .copied()
            .zip(statements.iter().cloned())
            .collect();
        let (ids, statements): (Vec<_>, Vec<_>) =
            rewrite_unvalued(written, &unvalued).into_iter().unzip();
        self.validate_statements(&statements, &ids)
    }

    /// Validates the statements of a program whose names are read
    /// (see [validate](Self::validate)).
    fn validate_statements(
        &mut self,
        statements: &[Statement],
        ids: &[StatementId],
    ) -> Result<Validation, Diagnostic> {
        assert_eq!(
            statements.len(),
            ids.len(),
            "statements and their pipeline ids must align"
        );

        self.declaration_directives(statements)?;
        let unstable = self.plan_imports(statements, ids)?;
        if !unstable.is_empty() {
            return Ok(Validation::Unstable(unstable));
        }

        let compiled = self.translate_statements(statements, ids)?;

        // The rows given through `import_rows` are data, which a check leaves out.
        // Their predicates are registered as those of the program's facts are.
        if !self.is_check() {
            for block in self.setup.imported {
                self.register_imported_rows(block)?;
            }
        }

        // Imports are resolved last, when every predicate's arity is known,
        // and so are the export checks that need an arity.
        let imports = self.resolve_imports(ids)?;
        let opened = self.open_unsized(&imports);
        self.validate_exports()?;
        let compiled = self.finish_program(compiled)?;

        Ok(Validation::Valid(Box::new(ValidatedProgram {
            compiled,
            imports,
            opened,
        })))
    }

    /// Creates the nulls of the blank nodes,
    /// and reads the prefixes, the base, the parameters, and the `@type` definitions
    /// before anything is resolved, typed, or evaluated.
    ///
    /// So a name may be used before its declaration,
    /// and `@type` definitions may refer to each other in any order.
    fn namespace(&mut self, statements: &[Statement]) -> Result<(), Diagnostic> {
        // Blank nodes get their nulls first, so that every occurrence of a label maps to the
        // same null.
        self.create_blank_nodes(statements);

        if let Err(problem) = NameScope::check_base(statements) {
            self.report_or_fail(problem)?;
        }

        self.state.scope = NameScope::of(statements);
        let parameters: Vec<_> = statements
            .iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Parameter(parameter)) => Some(parameter),
                _ => None,
            })
            .collect();

        // `@type` definitions come before anything typed or evaluated,
        // since parameters, declarations, and facts are all checked
        // against them.
        for statement in statements {
            if let Statement::Directive(Directive::Type(directive)) = statement
                && let Err(problem) = self.type_directive(directive)
            {
                self.report_or_fail(problem)?;
            }
        }

        // A second loop translates every definition once, so a bad field
        // is reported at its own directive however the definitions are
        // ordered.
        for statement in statements {
            if let Statement::Directive(Directive::Type(directive)) = statement {
                match self.definition_type(&directive.definition, directive.span) {
                    Ok(declared) => {
                        if let Some(label) = self.defined_label(directive) {
                            self.state.label_types.declare(&label, declared);
                        }
                    }
                    Err(problem) => self.report_or_fail(problem)?,
                }
            }
        }

        self.resolve_parameters(parameters)
    }

    /// Reads the column declarations and the inputs before the statements are translated,
    /// which follows [namespace](Self::namespace).
    ///
    /// A declaration that arrives after data, through [extend](crate::engine::Engine::extend),
    /// is checked against what the tables already contain,
    /// since the facts that it would have rejected are already stored.
    fn declaration_directives(&mut self, statements: &[Statement]) -> Result<(), Diagnostic> {
        let mut fresh = Vec::new();
        for (index, statement) in statements.iter().enumerate() {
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
            self.check_declaration_against_store(&name, span)?;
        }

        Ok(())
    }

    /// Runs projection pushdown, which decides what the loads leave out,
    /// and returns the stored imports that do not cover what the new plan reads.
    ///
    /// The new plan is checked against the plan that the stored tables were loaded under
    /// (see [check_stability](crate::engine::compile::import_plan::ImportPlan::check_stability)).
    /// A check plans nothing.
    fn plan_imports(
        &mut self,
        statements: &[Statement],
        ids: &[StatementId],
    ) -> Result<Vec<Instability>, Diagnostic> {
        // A check has no stored imports, and its rules read every column as written.
        if self.is_check() {
            return Ok(Vec::new());
        }

        let stored = std::mem::take(&mut self.state.plan);
        let survey = ImportSurvey::new(self, statements, ids)?;
        self.state.plan = if self.setup.retain_imports {
            ImportPlan::default()
        } else {
            prune_unread_columns(&survey, self)?
        };

        let loaded = self.stores.predicates.keys();
        Ok(self.state.plan.check_stability(stored, loaded))
    }

    /// Translates the statements one by one, and returns the compiled rules.
    ///
    /// The facts are collected as rows, the rules are compiled, and the directives take effect.
    fn translate_statements(
        &mut self,
        statements: &[Statement],
        ids: &[StatementId],
    ) -> Result<CompiledRules, Diagnostic> {
        let mut compiled = CompiledRules::default();
        for (index, statement) in statements.iter().enumerate() {
            let mark = self.stores.pipeline.mark_reports();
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
            };

            // What the statement's translation reported is about the statement,
            // and so, in a module instance, about that instance.
            // A statement built in code is quoted, since no label can point at it.
            let pipeline = &mut *self.stores.pipeline;
            pipeline.label_instances_in_reports(mark, ids[index]);
            pipeline.quote_built_statement_in_reports(mark, ids[index]);
            if let Err(problem) = outcome {
                let problem = self.about_statement(problem, ids[index]);

                // A statement that calls a nondeterministic function is evaluated anew by
                // every validation. So this validation may find a problem in a value that the
                // written program's validation did not compute, which is no bug of a stage.
                if self.is_staged() && is_volatile(statement) {
                    return Err(problem);
                }

                self.report_or_fail(problem)?;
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
            column_types,
            rule_columns,
            findings,
        } = types::analyze(
            &compiled.rules,
            &compiled.source_info(),
            &self.analysis_inputs(),
        );
        for types::TypeFinding { rule, diagnostic } in findings {
            let problem = match rule {
                Some(rule) => self.about_statement(diagnostic, compiled.sources[rule].statement),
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
            Err(problem) => {
                self.report_or_fail(problem)?;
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
            column_types,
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
                labels: &self.state.label_types,
            },
            open: &self.state.open,
            plan: &self.state.plan,
            previous: self.previous_types.as_ref(),
        }
    }

    /// Returns the column types with which the loaded program was analyzed by this
    /// validation's tables, for the predicates whose every column this validation stores.
    fn previous_by_table(
        &self,
        previous: &HashMap<String, Vec<Type>>,
    ) -> HashMap<TableId, Vec<Type>> {
        self.stores
            .predicates
            .iter()
            .filter(|(name, registered)| {
                !self
                    .state
                    .plan
                    .stored_layout(name, registered.width)
                    .prunes()
            })
            .filter_map(|(name, registered)| {
                let types = previous.get(name)?;
                (types.len() == registered.width).then(|| (registered.table, types.clone()))
            })
            .collect()
    }

    /// Resolves a fact for tracing into its predicate's table and its values.
    ///
    /// The fact's predicate is one that the engine stores whole.
    /// Nothing is stored, no column type is recorded, and an unknown predicate is not
    /// registered.
    pub(crate) fn trace_fact(
        &mut self,
        fact: &Fact,
    ) -> Result<(TableId, Vec<DataValue>), Diagnostic> {
        let positional = self.positional_fact(fact)?;
        let fact = positional.as_ref().unwrap_or(fact);
        let name = self.resolve(&fact.predicate, fact.span)?;
        let Some(&Registered { table, width }) = self.stores.predicates.get(&name) else {
            return Err(EngineError::UnknownPredicate { predicate: name }.diagnostic());
        };

        // A predicate stored whole has a table column for each argument.
        if fact.terms.len() != width {
            let written = fact.to_string();
            return Err(TraceError::FactArity {
                predicate: name,
                arity: width.into(),
                fact: written.strip_suffix(" .").unwrap_or(&written).to_owned(),
                found: fact.terms.len().into(),
            }
            .diagnostic());
        }

        // A label the program never mentioned has no stored null.
        let mut labels = Vec::new();
        collect_blank_nodes(fact, &mut labels);
        if let Some(label) = labels.into_iter().find(|label| {
            self.stores
                .dictionary
                .find_labeled_null(self.program_blanks, label)
                .is_none()
        }) {
            return Err(TraceError::UnknownBlankNode {
                label: label.to_owned(),
            }
            .diagnostic());
        }

        let values = fact
            .terms
            .iter()
            .map(|term| self.evaluate(term))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((table, values))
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
    fn create_blank_nodes(&mut self, statements: &[Statement]) {
        let mut labels: Vec<&str> = Vec::new();
        for statement in statements {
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
        let text = |span: Span| self.stores.pipeline.span_text(span).map(str::to_owned);
        let context = NormalizationContext {
            resolver: self,
            declarations: &self.state.declarations,
            prefixes: self.state.scope.prefixes(),
            text: &text,
        };
        normalization(&context)
    }

    /// Returns a rule in normal form, as [normalize](crate::analysis::normalize) does.
    pub(super) fn normalize(&self, rule: &Rule) -> Result<NormalizedRule, Diagnostic> {
        self.with_normalization(|context| analysis::normalize(rule, context))
    }

    /// Returns the rule with named arguments resolved to declared positions,
    /// or `None` if the rule uses no named arguments.
    pub(crate) fn positional_rule(&self, rule: &Rule) -> Result<Option<Rule>, Diagnostic> {
        self.with_normalization(|context| place_rule_arguments(rule, context))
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
        self.state
            .scope
            .lookup(identifier)
            .ok_or_else(|| match identifier {
                Identifier::Prefixed { prefix, .. } => TranslationError::UndeclaredPrefix {
                    prefix: prefix.clone(),
                }
                .at(span),
                // A qualified name that reaches translation belongs to no module instance,
                // since linking resolves the names of a program that uses modules.
                Identifier::Qualified { module, name } => {
                    TranslationError::QualifiedWithoutModules {
                        module: module.clone(),
                        name: name.clone(),
                    }
                    .at(span)
                }
                Identifier::Bare(_) | Identifier::Iri(_) => {
                    unreachable!("bare and absolute names always resolve")
                }
            })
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
    /// and registers it on first use.
    ///
    /// The table has a column for each argument that the load stores,
    /// which is each one unless the import plan prunes some.
    /// A name is one predicate, so a use with another arity than an earlier one is an error.
    /// `shown` returns the name that this error shows.
    fn register_table(
        &mut self,
        name: String,
        arity: usize,
        span: Option<Span>,
        shown: impl FnOnce(&str) -> String,
    ) -> Result<TableId, Diagnostic> {
        let width = self.state.plan.layout_of(&name, arity).delivered_width();
        if let Some(&Registered {
            table,
            width: registered_width,
        }) = self.stores.predicates.get(&name)
        {
            let registered = self
                .state
                .plan
                .stored_layout(&name, registered_width)
                .arity();
            if registered != arity {
                return Err(TranslationError::ArityMismatch {
                    name: shown(name.as_str()),
                    arity: arity.into(),
                    registered: registered.into(),
                }
                .at(span));
            }

            // Uses of one arity have the same pruning, so their tables have the same width.
            debug_assert_eq!(registered_width, width, "uses of one arity have one width");
            return Ok(table);
        }

        let table = self.stores.manager.register(name.clone(), width);
        self.stores
            .predicates
            .insert(name, Registered { table, width });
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

    fn label_types(&self) -> &LabelTypes {
        &self.state.label_types
    }

    fn context(&self) -> EvaluationContext {
        self.setup.context
    }
}

/// The validator compiles rules into the engine's tables,
/// with the columns that its import plan stores.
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

    fn layout(&self, predicate: &str, arity: usize) -> ColumnLayout {
        self.state.plan.layout_of(predicate, arity)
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
