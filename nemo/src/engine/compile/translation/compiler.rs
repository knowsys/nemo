//! The compiler of one rule, from its [normal form](crate::analysis::normalize):
//! its body atoms and their conditions, negated atoms, heads and aggregates.
//!
//! The compiler refers to values by [rule column](crate::engine::compile::compiled).

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    function::{OpCode, StackProgram},
    management::TableId,
    value::{DataValue, ValueRef},
};

use crate::{
    analysis::{
        AGGREGATE_RESULT, Condition, FilterOrigin, StackProgramBuilder, TermResolver,
        VariableScope, constant_value, evaluate, hidden::is_hidden, terms::collect_aggregates,
    },
    diagnostics::TranslationError,
    engine::{
        compile::compiled::{
            AggregateColumn, BodyAtom, CompiledAggregate, CompiledAggregateFunction,
            ComputedColumn, ExistentialAtom, ExistentialTerm, HeadAtom, NegatedAtom, NegatedColumn,
            RuleBinding, RuleFilter, VariableId,
        },
        compile::{layout::ColumnLayout, translation::unsupported},
    },
    model::{Aggregate, Atom, Identifier, Operation, Span, Term, TermKind, VariableKind},
};

/// Returns the diagnostic of an unsafe rule, for a variable that the body does not bind.
///
/// `role` says what the variable is used as, such as a head variable.
fn unsafe_variable(role: &str, variable: &str, span: Option<Span>) -> Diagnostic {
    TranslationError::UnsafeVariable {
        role: role.to_owned(),
        variable: variable.to_owned(),
    }
    .at(span)
}

/// What the compilation of a normalized rule reads and registers besides the rule:
/// what the program's terms stand for, a table per predicate,
/// which columns of a predicate are stored, and where warnings go.
///
/// The translation compiles into the engine's tables, with the columns that its import plan
/// stores.
pub(crate) trait RuleCompilation {
    /// Returns what the terms of the program stand for.
    fn resolver(&self) -> &dyn TermResolver;

    /// Returns the table of a predicate that an atom reads or writes with `arity` stored
    /// columns, and registers it on first use.
    ///
    /// Fails for a name that does not resolve,
    /// and for another number of columns than an earlier use of the predicate.
    fn table(
        &mut self,
        predicate: &Identifier,
        arity: usize,
        span: Option<Span>,
    ) -> Result<TableId, Diagnostic>;

    /// Returns which of the `arity` columns of a predicate, given by its resolved name,
    /// are stored.
    fn layout(&self, predicate: &str, arity: usize) -> ColumnLayout;

    /// Returns the table of the [unit predicate](crate::analysis::hidden::Hidden::Unit) with its one row,
    /// which a body without positive atoms reads.
    fn unit_table(&mut self) -> Result<TableId, Diagnostic>;

    /// Reports a warning about a rule.
    fn warn(&mut self, warning: Diagnostic);

    /// Returns whether a value can be stored, as a constant that a head creates must be.
    fn representable(&mut self, value: ValueRef<'_>) -> bool;
}

/// The state of the compilation of one rule.
pub(crate) struct RuleCompiler<'c> {
    /// What the compilation reads and registers besides the rule.
    pub(super) context: &'c mut dyn RuleCompilation,
    /// The rule column of each variable, by name.
    pub(super) names: HashMap<String, VariableId>,
    /// The number of variables so far.
    pub(super) variables: usize,
    /// The body atoms compiled so far.
    pub(super) body: Vec<BodyAtom>,
    /// The filters compiled so far.
    pub(super) filters: Vec<RuleFilter>,
    /// The bindings compiled so far.
    pub(super) bindings: Vec<RuleBinding>,
    /// The computed columns compiled so far.
    pub(super) computed: Vec<ComputedColumn>,
    /// Whether a constant condition proved the rule can never fire.
    pub(super) never_fires: bool,
}

impl<'c> RuleCompiler<'c> {
    /// Creates a compiler with nothing compiled yet.
    pub(crate) fn new(context: &'c mut dyn RuleCompilation) -> Self {
        Self {
            context,
            names: HashMap::new(),
            variables: 0,
            body: Vec::new(),
            filters: Vec::new(),
            bindings: Vec::new(),
            computed: Vec::new(),
            never_fires: false,
        }
    }
}

/// The post program of one head expression around an aggregate, as the head is compiled:
/// its inputs are still rule columns.
struct RawPost {
    /// The index of the expression's aggregate among the head's aggregate functions.
    aggregate: usize,
    /// The inputs as rule columns, or [AGGREGATE_RESULT] for the aggregate's result.
    inputs: Vec<usize>,
    /// The program.
    program: StackProgram,
}

/// Returns the post programs of an aggregate head,
/// with their inputs mapped to positions in a row of the aggregation's output.
///
/// Such a row has the group columns followed by the aggregates' results.
/// An input that is a rule column is mapped to its position in the group,
/// and [AGGREGATE_RESULT] to the position of the result of the expression's own aggregate.
fn post_columns(raw_posts: Vec<RawPost>, group: &[usize]) -> Vec<ComputedColumn> {
    raw_posts
        .into_iter()
        .map(|post| ComputedColumn {
            inputs: post
                .inputs
                .into_iter()
                .map(|id| {
                    if id == AGGREGATE_RESULT {
                        // The placeholder stands for the result of this expression's own
                        // aggregate.
                        group.len() + post.aggregate
                    } else {
                        group
                            .iter()
                            .position(|&existing| existing == id)
                            .expect("post inputs joined the group above")
                    }
                })
                .collect(),
            program: post.program,
        })
        .collect()
}

impl RuleCompiler<'_> {
    /// Returns the written name of each of the first `width` rule columns,
    /// for the messages of the type analysis.
    ///
    /// A column without a written name has `None`,
    /// which includes the column of a [hidden](crate::analysis::hidden::Hidden) variable.
    /// A name can also belong to a computed column, for a variable that an assignment binds.
    pub(super) fn source_names(&self, width: usize) -> Vec<Option<String>> {
        let mut names = vec![None; width];
        for (name, &variable) in &self.names {
            if is_hidden(name) {
                continue;
            }

            if let Some(slot) = names.get_mut(variable) {
                *slot = Some(name.clone());
            }
        }

        names
    }

    /// Compiles a positive body atom of a normalized body,
    /// which has a variable of its own at every column.
    pub(super) fn body_atom(&mut self, atom: &Atom) -> Result<(), Diagnostic> {
        let name = self
            .context
            .resolver()
            .resolve(&atom.predicate, atom.span)?;
        let layout = self.context.layout(&name, atom.terms.len());
        let table = self
            .context
            .table(&atom.predicate, layout.delivered(), atom.span)?;

        let mut variables = Vec::with_capacity(layout.delivered());
        for (position, term) in atom.terms.iter().enumerate() {
            // A pruned column is not stored, and no rule reads its term,
            // so there is nothing to bind.
            if layout.is_pruned(position) {
                continue;
            }

            let TermKind::Variable(variable) = &term.kind else {
                unreachable!("a normalized atom has a variable at every column")
            };
            let id = match variable.kind {
                // Each `_` gets its own fresh variable, which nothing reads.
                VariableKind::Anonymous => self.fresh(),
                _ => self.variable(&variable.name),
            };
            variables.push(id);
        }

        self.body.push(BodyAtom { table, variables });
        Ok(())
    }

    /// Compiles a condition of a normalized body.
    ///
    /// A constant, a parameter or a repeated variable at a column becomes an identity filter,
    /// since it means term identity (`=`), not value equality.
    /// A binding constrains its column, an assignment becomes a computed column,
    /// and a filter a condition over bound variables.
    pub(super) fn condition(&mut self, condition: &Condition) -> Result<(), Diagnostic> {
        match condition {
            Condition::Constant {
                variable,
                term,
                value,
            } => {
                let id = self.column_of(variable);
                self.equality_filter(
                    vec![id],
                    vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Same],
                    vec![value.clone()],
                    FilterOrigin::Constant(term.span),
                );
            }
            Condition::Repeated {
                variable,
                first,
                span,
            } => {
                let inputs = vec![self.column_of(variable), self.column_of(first)];
                self.equality_filter(
                    inputs,
                    vec![OpCode::Input(0), OpCode::Input(1), OpCode::Same],
                    Vec::new(),
                    FilterOrigin::Repeated(*span),
                );
            }
            Condition::Binding { target, expression } => {
                let (inputs, program) =
                    self.compile_term(expression, VariableScope::Rule(&self.names))?;
                let target = self.column_of(target);
                self.bindings.push(RuleBinding {
                    target,
                    inputs,
                    program,
                    span: expression.span,
                });
            }
            Condition::Assignment {
                variable,
                expression,
            } => {
                let (inputs, program) =
                    self.compile_term(expression, VariableScope::Rule(&self.names))?;
                let column = self.computed_program(inputs, program);
                self.names.insert(variable.clone(), column);
            }
            Condition::Filter { operation, origin } => self.filter(operation, *origin)?,
        }

        Ok(())
    }

    /// Returns the rule column of a variable that a body atom binds.
    fn column_of(&self, variable: &str) -> VariableId {
        *self
            .names
            .get(variable)
            .expect("the conditions of a normalized body read variables that its atoms bind")
    }

    /// Adds the atom that a body without positive atoms reads,
    /// which matches the one row of the [unit predicate](crate::analysis::hidden::Hidden::Unit).
    ///
    /// So the body's conditions are evaluated once.
    pub(super) fn unit_atom(&mut self) -> Result<(), Diagnostic> {
        let table = self.context.unit_table()?;
        let variable = self.fresh();
        self.body.push(BodyAtom {
            table,
            variables: vec![variable],
        });
        Ok(())
    }

    /// Compiles a negated body atom.
    ///
    /// A variable that the positive body binds becomes a shared column,
    /// and every other column is private to the atom.
    /// Constants and repeated variables become filters over the atom's own columns.
    /// A variable that the positive body does not bind is local to one negated atom,
    /// so using it in two of them is an error.
    /// `foreign` contains the local variables of the earlier negated atoms,
    /// with the positions of their atoms.
    pub(super) fn negated_atom(
        &mut self,
        atom: &Atom,
        foreign: &mut HashMap<String, Option<Span>>,
    ) -> Result<NegatedAtom, Diagnostic> {
        let name = self
            .context
            .resolver()
            .resolve(&atom.predicate, atom.span)?;
        let layout = self.context.layout(&name, atom.terms.len());
        let table = self
            .context
            .table(&atom.predicate, layout.delivered(), atom.span)?;

        let mut negated = NegatedColumns::default();
        for (position, term) in atom.terms.iter().enumerate() {
            // A pruned column is not stored, and no rule reads its term,
            // so there is nothing to bind.
            if layout.is_pruned(position) {
                continue;
            }

            let column = self.negated_column(term, &mut negated, foreign)?;
            negated.columns.push(column);
        }

        // This atom's local variables are foreign to the later negated atoms.
        for (name, _) in negated.local {
            foreign.insert(name, atom.span);
        }

        Ok(NegatedAtom {
            table,
            columns: negated.columns,
            filters: negated.filters,
        })
    }

    /// Returns the kind of column that one term of a negated atom stands for,
    /// and adds the filters that it needs over the atom's own columns.
    ///
    /// Filters and first occurrences refer to delivered columns, the columns gathered so far.
    /// Pruning can make a term's delivered position smaller than its position among the kept
    /// columns.
    fn negated_column(
        &mut self,
        term: &Term,
        negated: &mut NegatedColumns,
        foreign: &HashMap<String, Option<Span>>,
    ) -> Result<NegatedColumn, Diagnostic> {
        let position = negated.columns.len();
        match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                if let Some(&id) = self.names.get(&variable.name) {
                    return Ok(match negated.shared_at.get(&id) {
                        None => {
                            negated.shared_at.insert(id, position);
                            NegatedColumn::Shared(id)
                        }

                        // A bound variable written again: the later occurrence is a private
                        // column that must be identical to the first.
                        Some(&first) => {
                            negated
                                .filters
                                .push(equal_columns(first, position, term.span));
                            NegatedColumn::Private
                        }
                    });
                }
                if foreign.contains_key(&variable.name) {
                    return Err(TranslationError::UnboundAcrossNegations {
                        variable: variable.name.clone(),
                    }
                    .at(term.span));
                }

                match negated.local.get(&variable.name) {
                    None => {
                        negated.local.insert(variable.name.clone(), position);
                    }
                    Some(&first) => negated
                        .filters
                        .push(equal_columns(first, position, term.span)),
                }

                Ok(NegatedColumn::Private)
            }
            TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                Ok(NegatedColumn::Private)
            }
            TermKind::Variable(variable) if variable.kind != VariableKind::Global => Err(
                unsupported("an existential variable in a negated atom", term.span),
            ),
            _ => {
                // A ground term, or a parameter, becomes a private column constrained to its
                // value.
                let Some(value) = constant_value(self.context.resolver(), term)? else {
                    return Err(unsupported_nondeterministic(
                        "a nondeterministic function in a negated atom",
                        term.span,
                    ));
                };
                negated.filters.push(RuleFilter {
                    inputs: vec![position],
                    program: StackProgram::new(
                        vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Same],
                        vec![value],
                        1,
                    ),
                    origin: FilterOrigin::Constant(term.span),
                });
                Ok(NegatedColumn::Private)
            }
        }
    }

    /// Compiles one atom of an existential head.
    ///
    /// Universal variables join the frontier, existential variables are numbered in order of
    /// first mention, and every other term is a constant.
    /// A term that calls a nondeterministic function is refused, since it is no constant.
    /// The head's atoms share `frontier` and `existentials`, the numbers of the existential
    /// variables by name.
    pub(super) fn existential_atom(
        &mut self,
        atom: &Atom,
        frontier: &mut Vec<usize>,
        existentials: &mut HashMap<String, usize>,
    ) -> Result<ExistentialAtom, Diagnostic> {
        let table = self
            .context
            .table(&atom.predicate, atom.terms.len(), atom.span)?;
        let mut columns = Vec::with_capacity(atom.terms.len());
        for term in &atom.terms {
            let column = match &term.kind {
                TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                    let Some(&id) = self.names.get(&variable.name) else {
                        return Err(unsafe_variable("head variable", &variable.name, term.span));
                    };

                    let index = match frontier.iter().position(|&column| column == id) {
                        Some(index) => index,
                        None => {
                            frontier.push(id);
                            frontier.len() - 1
                        }
                    };
                    ExistentialTerm::Frontier(index)
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Existential => {
                    let next = existentials.len();
                    let index = *existentials.entry(variable.name.clone()).or_insert(next);
                    ExistentialTerm::Existential(index)
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                    return Err(TranslationError::AnonymousAsValue.at(term.span));
                }
                _ => {
                    let Some(value) = constant_value(self.context.resolver(), term)? else {
                        return Err(unsupported_nondeterministic(
                            "a nondeterministic function in the head of a rule with \
                             existential variables",
                            term.span,
                        ));
                    };

                    // A constant that cannot be stored is an error at its position,
                    // rather than at the first row that the head creates.
                    if !self.context.representable(value.as_ref()) {
                        return Err(TranslationError::Unrepresentable.at(term.span));
                    }
                    ExistentialTerm::Constant(value)
                }
            };
            columns.push(column);
        }

        Ok(ExistentialAtom { table, columns })
    }

    /// Compiles a head atom with aggregates.
    ///
    /// The positions without an aggregate form the group,
    /// and an expression there becomes a computed group column.
    /// The input, value and scope variables of each aggregate resolve to rule columns,
    /// and an expression around an aggregate becomes a post program over the aggregation's
    /// output.
    pub(super) fn aggregate_head(&mut self, atom: &Atom) -> Result<CompiledAggregate, Diagnostic> {
        let table = self
            .context
            .table(&atom.predicate, atom.terms.len(), atom.span)?;

        let mut group: Vec<usize> = Vec::new();
        let mut positions: Vec<usize> = Vec::new();
        let mut columns: Vec<AggregateColumn> = Vec::new();
        let mut functions: Vec<CompiledAggregateFunction> = Vec::new();
        let mut raw_posts: Vec<RawPost> = Vec::new();

        for term in &atom.terms {
            let mut found = Vec::new();
            collect_aggregates(term, &mut found);
            let reference = match (&term.kind, found.len()) {
                (TermKind::Aggregate(aggregate), _) => {
                    functions.push(self.aggregate_parts(aggregate)?);
                    AggregateColumn::Result(functions.len() - 1)
                }
                (_, 0) => {
                    let id = self.group_column(term)?;
                    if positions.contains(&id) {
                        return Err(unsupported(
                            "a repeated column in an aggregate head",
                            term.span,
                        ));
                    }

                    positions.push(id);
                    let index = match group.iter().position(|&existing| existing == id) {
                        Some(index) => index,
                        None => {
                            group.push(id);
                            group.len() - 1
                        }
                    };
                    AggregateColumn::Group(index)
                }
                (_, 1) => {
                    functions.push(self.aggregate_parts(found[0])?);
                    let (inputs, program) =
                        self.compile_term(term, VariableScope::AggregateHead(&self.names))?;
                    raw_posts.push(RawPost {
                        aggregate: functions.len() - 1,
                        inputs,
                        program,
                    });
                    AggregateColumn::Post(raw_posts.len() - 1)
                }
                _ => {
                    return Err(TranslationError::CombinedAggregates.at(term.span));
                }
            };
            columns.push(reference);
        }

        // Variables combined with an aggregate result join the group.
        for post in &raw_posts {
            for &id in &post.inputs {
                if id != AGGREGATE_RESULT && !group.contains(&id) {
                    group.push(id);
                }
            }
        }

        self.check_aggregate(&group, &functions, atom.span)?;
        let post = post_columns(raw_posts, &group);

        Ok(CompiledAggregate {
            table,
            group,
            functions,
            post,
            columns,
        })
    }

    /// Checks an aggregate head's functions against its group.
    ///
    /// No aggregate may aggregate a group variable written in the rule.
    fn check_aggregate(
        &self,
        group: &[usize],
        functions: &[CompiledAggregateFunction],
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        for function in functions {
            if let Some(variable) = function
                .input
                .iter()
                .chain(&function.value)
                .filter(|column| group.contains(column))
                .find_map(|&column| self.written_name(column))
            {
                return Err(TranslationError::AggregatedGroupColumn { variable }.at(span));
            }
        }

        Ok(())
    }

    /// Returns the rule column of a position of an aggregate head without an aggregate:
    /// the column of a group variable, or a computed column for an expression.
    fn group_column(&mut self, term: &Term) -> Result<usize, Diagnostic> {
        match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                match self.names.get(&variable.name) {
                    Some(&id) => Ok(id),
                    None => Err(unsafe_variable("head variable", &variable.name, term.span)),
                }
            }
            TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                Err(TranslationError::AnonymousAsValue.at(term.span))
            }
            TermKind::Variable(variable) if variable.kind == VariableKind::Existential => {
                unreachable!("a head with an existential variable is not an aggregate head")
            }
            _ => {
                let (inputs, program) =
                    self.compile_term(term, VariableScope::Rule(&self.names))?;
                Ok(self.computed_program(inputs, program))
            }
        }
    }

    /// Returns the written name of a variable that binds a rule column,
    /// or `None` if only a [hidden](crate::analysis::hidden::Hidden) variable binds it.
    fn written_name(&self, column: usize) -> Option<String> {
        self.names
            .iter()
            .find(|(name, id)| **id == column && !is_hidden(name))
            .map(|(name, _)| name.clone())
    }

    /// Compiles the parts of an aggregate: the function, the aggregated column,
    /// and the scope columns.
    ///
    /// An input expression becomes a computed column.
    fn aggregate_parts(
        &mut self,
        aggregate: &Aggregate,
    ) -> Result<CompiledAggregateFunction, Diagnostic> {
        let kind = aggregate.kind;
        let input = match &aggregate.input {
            None => None,
            Some(input) => Some(self.aggregate_column(input)?),
        };
        let value = match &aggregate.value {
            None => None,
            Some(term) => Some(self.aggregate_column(term)?),
        };
        if aggregate.legacy_list {
            // A scope list after a comma means the same as one after `per`,
            // but the keyword makes it explicit.
            let mut warning = TranslationError::LegacyScopeList.diagnostic();
            if let Some(span) = aggregate.span {
                warning = warning.with_label(span, "write `per` before the variables");
            }

            self.context.warn(warning);
        }

        let mut scope = Vec::new();
        for variable in &aggregate.scope {
            if variable.kind != VariableKind::Universal {
                return Err(TranslationError::ScopeVariableKind.at(aggregate.span));
            }
            let Some(&id) = self.names.get(&variable.name) else {
                return Err(unsafe_variable(
                    "scope variable",
                    &variable.name,
                    aggregate.span,
                ));
            };

            // A repeated variable, or the input itself, adds nothing to the scope.
            if input != Some(id) && value != Some(id) && !scope.contains(&id) {
                scope.push(id);
            }
        }

        // `#count()` counts the body matches, so all body variables together identify a
        // contribution.
        let scope = (!aggregate.counts_matches()).then_some(scope);

        Ok(CompiledAggregateFunction {
            kind,
            input,
            value,
            scope,
        })
    }

    /// Returns the rule column of one operand of an aggregate:
    /// the variable's column for a bound variable, and a computed column for an expression.
    fn aggregate_column(&mut self, term: &Term) -> Result<usize, Diagnostic> {
        match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                match self.names.get(&variable.name) {
                    Some(&id) => Ok(id),
                    None => Err(unsafe_variable(
                        "aggregated variable",
                        &variable.name,
                        term.span,
                    )),
                }
            }
            _ => {
                let (inputs, program) =
                    self.compile_term(term, VariableScope::Rule(&self.names))?;
                Ok(self.computed_program(inputs, program))
            }
        }
    }

    /// Compiles a head atom over rule columns.
    ///
    /// Constants, parameters, expressions and repeated variables become computed columns.
    pub(super) fn head_atom(&mut self, atom: &Atom) -> Result<HeadAtom, Diagnostic> {
        let table = self
            .context
            .table(&atom.predicate, atom.terms.len(), atom.span)?;

        let mut columns = Vec::with_capacity(atom.terms.len());
        for term in &atom.terms {
            let column = match &term.kind {
                TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                    let Some(&id) = self.names.get(&variable.name) else {
                        return Err(unsafe_variable("head variable", &variable.name, term.span));
                    };
                    if columns.contains(&id) {
                        // A variable repeated in the head atom becomes a computed copy.
                        self.computed_column(vec![id], vec![OpCode::Input(0)], Vec::new())
                    } else {
                        id
                    }
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                    return Err(TranslationError::AnonymousAsValue.at(term.span));
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
                    // A parameter becomes a computed column with its value.
                    let value = self
                        .context
                        .resolver()
                        .parameter(&variable.name, term.span)?;
                    self.computed_column(Vec::new(), vec![OpCode::Constant(0)], vec![value])
                }
                TermKind::Variable(_) => {
                    unreachable!("a head with an existential variable compiles as existential")
                }
                TermKind::Aggregate(_) => {
                    unreachable!("a head atom with an aggregate compiles as an aggregate head")
                }
                TermKind::Operation(_)
                | TermKind::Tuple(_)
                | TermKind::Map { .. }
                | TermKind::Function { .. } => {
                    // A head expression becomes a computed column over its variables.
                    // A ground expression is evaluated once, to a constant,
                    // unless it calls a nondeterministic function such as `RAND()`,
                    // which is evaluated per row.
                    let (inputs, program) =
                        self.compile_term(term, VariableScope::Rule(&self.names))?;
                    let constant = if inputs.is_empty() {
                        constant_value(self.context.resolver(), term)?
                    } else {
                        None
                    };
                    match constant {
                        Some(value) => {
                            self.computed_column(Vec::new(), vec![OpCode::Constant(0)], vec![value])
                        }
                        None => self.computed_program(inputs, program),
                    }
                }
                _ => {
                    // A ground term becomes a computed column with its value.
                    let value = evaluate(self.context.resolver(), term)?;
                    self.computed_column(Vec::new(), vec![OpCode::Constant(0)], vec![value])
                }
            };
            columns.push(column);
        }

        Ok(HeadAtom { table, columns })
    }

    /// Compiles a body operation into a filter over bound variables.
    ///
    /// A ground condition is compiled like any other,
    /// and [constant folding](crate::engine::compile::optimize::fold_constants) evaluates it
    /// once.
    fn filter(&mut self, operation: &Operation, origin: FilterOrigin) -> Result<(), Diagnostic> {
        let mut builder = StackProgramBuilder::default();
        builder.operation(
            self.context.resolver(),
            VariableScope::Rule(&self.names),
            operation,
        )?;
        let inputs = builder.inputs.clone();
        let program = builder.finish(operation.span)?;
        self.filters.push(RuleFilter {
            inputs,
            program,
            origin,
        });
        Ok(())
    }

    /// Compiles a term into a program, and returns the columns that feed the program,
    /// in input order, with the program.
    ///
    /// `scope` decides which variables the term may read.
    fn compile_term(
        &self,
        term: &Term,
        scope: VariableScope<'_>,
    ) -> Result<(Vec<VariableId>, StackProgram), Diagnostic> {
        let mut builder = StackProgramBuilder::default();
        builder.term(self.context.resolver(), scope, term)?;
        let inputs = builder.inputs.clone();
        Ok((inputs, builder.finish(term.span)?))
    }

    /// Returns the id of a named variable, and assigns a fresh one on first use.
    pub(super) fn variable(&mut self, name: &str) -> VariableId {
        if let Some(&id) = self.names.get(name) {
            return id;
        }

        let id = self.fresh();
        self.names.insert(name.to_owned(), id);
        id
    }

    /// Returns a fresh, unnamed variable id.
    pub(super) fn fresh(&mut self) -> VariableId {
        let id = self.variables;
        self.variables += 1;
        id
    }

    /// Records an equality filter, given the parts of its program.
    fn equality_filter(
        &mut self,
        inputs: Vec<VariableId>,
        operations: Vec<OpCode>,
        constants: Vec<DataValue>,
        origin: FilterOrigin,
    ) {
        let arity = inputs.len();
        let program = StackProgram::new(operations, constants, arity);
        self.filters.push(RuleFilter {
            inputs,
            program,
            origin,
        });
    }

    /// Records a computed column, given the parts of its program, and returns its rule column.
    fn computed_column(
        &mut self,
        inputs: Vec<VariableId>,
        operations: Vec<OpCode>,
        constants: Vec<DataValue>,
    ) -> usize {
        let arity = inputs.len();
        let program = StackProgram::new(operations, constants, arity);
        self.computed_program(inputs, program)
    }

    /// Records a computed column with a compiled program, and returns its rule column.
    fn computed_program(&mut self, inputs: Vec<VariableId>, program: StackProgram) -> usize {
        self.computed.push(ComputedColumn { inputs, program });
        self.variables + self.computed.len() - 1
    }
}

/// The columns of a negated atom gathered so far,
/// and what the compilation of the remaining columns needs.
#[derive(Default)]
struct NegatedColumns {
    /// The columns, by delivered position.
    columns: Vec<NegatedColumn>,
    /// The filters over the atom's own columns.
    filters: Vec<RuleFilter>,
    /// Per bound variable, the delivered position of its first occurrence.
    shared_at: HashMap<VariableId, usize>,
    /// Per local variable of the atom, the delivered position of its first occurrence.
    local: HashMap<String, usize>,
}

/// Returns the error for a call of a nondeterministic function at a column that takes no
/// expression, where it would be called once for the whole rule instead of once per row.
fn unsupported_nondeterministic(what: &str, span: Option<Span>) -> Diagnostic {
    unsupported(what, span)
        .with_hint("assign its value to a variable in the body, as in `?v = RAND()`")
}

/// Returns the filter that requires two columns of a negated atom to be identical,
/// for a variable written again at delivered position `position`.
fn equal_columns(first: usize, position: usize, span: Option<Span>) -> RuleFilter {
    RuleFilter {
        inputs: vec![first, position],
        program: StackProgram::new(
            vec![OpCode::Input(0), OpCode::Input(1), OpCode::Same],
            Vec::new(),
            2,
        ),
        origin: FilterOrigin::Repeated(span),
    }
}
