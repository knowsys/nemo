//! Filter pushdown: the stage that makes an import leave out the rows that no rule can use.
//!
//! A *reader* of an imported predicate is a positive body atom of the predicate.
//! The stage applies to an imported predicate that only rule bodies read, and only positively,
//! if every reader constrains some column in one of two ways:
//! - by a constant in the atom;
//! - by a body comparison between a ground value and an expression over one of the atom's
//!   variables. Such a comparison holds for every match of the rule,
//!   wherever else the variable occurs.
//!
//! Each import of the predicate then gets one more condition in its `where` clause:
//! the disjunction, over the readers, of each reader's constraints.
//! The import delivers only the rows that satisfy it,
//! and an import that can ask its source for fewer rows, such as a SPARQL query, does so.
//! A condition names the columns that it tests, so the stage names the columns of an import
//! that does not name them.
//!
//! Every rule keeps its own filter, since the import delivers the rows that any reader uses.
//!
//! The stage narrows the predicate: the engine stores a part of what the written import
//! delivers. So it leaves a protected predicate alone, and says that it does not keep a
//! narrowed one whole.
//! A proof over the narrowed program becomes one over the written program when each fact that
//! a narrowed import derives is derived by the written import,
//! since the rules are the same and every row of a narrowed import is a row of the written one.

use std::collections::{HashMap, HashSet};

use nemo_physical::function::StackProgram;

use crate::{
    model::{
        Atom, Directive, Identifier, ImportDirective, Literal, Operation, Operator, Rule,
        Statement, Substitution, Term, TermKind, Variable, VariableKind, Walk,
    },
    pipeline::{Commit, ProofDag, RecoveryContext, StatementId, Transformation},
};

/// The filter pushdown stage (see the module documentation).
#[derive(Debug, Default)]
pub(crate) struct FilterPushdown;

impl FilterPushdown {
    /// The stage's name.
    pub(crate) const NAME: &'static str = "filter";
}

/// What one application of the stage notes:
/// the predicates whose imports it narrowed, and the narrowed imports.
#[derive(Debug, Default)]
pub(crate) struct NarrowedImports {
    /// The narrowed predicates, by resolved name.
    predicates: HashSet<String>,
    /// The narrowed imports, mapped to the imports that they replace.
    replaced: HashMap<StatementId, StatementId>,
}

impl Transformation for FilterPushdown {
    type TransformationRecord = NarrowedImports;

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn apply(&self, commit: &mut Commit<'_>) -> NarrowedImports {
        let mut record = NarrowedImports::default();
        let program = Readers::of(commit);
        for (predicate, readers) in program.constrained() {
            let Some(arity) = readers.first().map(|reader| reader.arity) else {
                continue;
            };
            let conjunctions = readers.iter().map(Reader::conjunction).collect();
            let Some(condition) = disjoin(conjunctions) else {
                continue;
            };

            for &id in &program.imports[predicate] {
                let Statement::Directive(Directive::Import(import)) = commit.statement(id) else {
                    continue;
                };
                if let Some(narrowed) = narrowed(import, arity, &condition) {
                    let replacing =
                        commit.replace(id, Statement::Directive(Directive::Import(narrowed)));
                    record.replaced.insert(replacing, id);
                    record.predicates.insert(predicate.clone());
                }
            }
        }

        record
    }

    /// A narrowed import derives a part of what the written import derives,
    /// from the same premises, so its nodes become nodes of the written import.
    fn recover_proof(
        &self,
        record: &NarrowedImports,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        context.recover_replaced_statements(proof, &record.replaced)
    }

    /// The stage keeps every predicate whole except those whose imports it narrowed.
    fn keeps_whole(&self, record: &NarrowedImports, predicate: &str) -> bool {
        !record.predicates.contains(predicate)
    }
}

/// What the readers of one positive body atom constrain.
struct Reader {
    /// The number of columns of the atom.
    arity: usize,
    /// The constraints, over the [placeholders](placeholder) of the atom's columns.
    constraints: Vec<Operation>,
}

impl Reader {
    /// Returns the conjunction of the reader's constraints.
    ///
    /// # Panics
    ///
    /// Panics for a reader without constraints.
    fn conjunction(&self) -> Operation {
        conjoin(self.constraints.clone()).expect("a constrained reader has a constraint")
    }
}

/// The imported predicates of a program that the stage may narrow, with their readers.
struct Readers {
    /// The import directives of each imported predicate, by resolved name.
    imports: HashMap<String, Vec<StatementId>>,
    /// The predicates that the stage leaves alone.
    ///
    /// These are the protected predicates, those that a fact, a rule head or an `@input` give
    /// facts, those that the written program derives, though an earlier stage may have
    /// replaced their rules by an import, and those that some rule negates.
    kept: HashSet<String>,
    /// Per imported predicate, its readers, or `None` once a reader constrains nothing.
    readers: HashMap<String, Option<Vec<Reader>>>,
}

impl Readers {
    /// Collects the imports of a commit's program and their readers.
    fn of(commit: &Commit<'_>) -> Self {
        let mut program = Self {
            imports: HashMap::new(),
            kept: HashSet::new(),
            readers: HashMap::new(),
        };
        let resolve = |identifier: &Identifier| commit.resolve(identifier).ok();

        let ids = commit.ids();
        for &id in &ids {
            match commit.statement(id) {
                Statement::Fact(fact) => program.kept.extend(resolve(&fact.predicate)),
                Statement::Rule(rule) => {
                    for atom in &rule.head {
                        program.kept.extend(resolve(&atom.predicate));
                    }
                }
                Statement::Directive(Directive::Import(import)) => {
                    if let Some(name) = resolve(&import.predicate) {
                        program.imports.entry(name).or_default().push(id);
                    }
                }
                Statement::Directive(Directive::Input(input)) => {
                    program.kept.extend(resolve(&input.predicate));
                }
                Statement::Directive(_) => {}
            }
        }

        for &id in &ids {
            match commit.statement(id) {
                Statement::Rule(rule) => program.read_by(&rule.body, rule, &resolve),
                // The atoms of an import's `where` clause read their predicates as a body does.
                Statement::Directive(Directive::Import(import)) => {
                    let body: Vec<Literal> = import
                        .bindings
                        .iter()
                        .cloned()
                        .map(Literal::Positive)
                        .collect();
                    let bindings = Rule::new(Vec::new(), body.clone());
                    program.read_by(&body, &bindings, &resolve);
                }
                _ => {}
            }
        }

        let kept: Vec<String> = program
            .imports
            .keys()
            .filter(|name| commit.is_protected(name) || commit.written_derives(name))
            .cloned()
            .collect();
        program.kept.extend(kept);
        program
    }

    /// Notes the readers among the literals of a body, whose rule is `rule`.
    fn read_by(
        &mut self,
        body: &[Literal],
        rule: &Rule,
        resolve: &dyn Fn(&Identifier) -> Option<String>,
    ) {
        let comparisons = simple_comparisons(rule);
        for literal in body {
            let (atom, positive) = match literal {
                Literal::Positive(atom) => (atom, true),
                Literal::Negative(atom) => (atom, false),
                Literal::Operation(_) => continue,
            };
            let Some(name) = resolve(&atom.predicate) else {
                continue;
            };
            if !self.imports.contains_key(&name) {
                continue;
            }
            if !positive {
                self.kept.insert(name);
                continue;
            }

            let reader = Reader {
                arity: atom.terms.len(),
                constraints: constraints(atom, &comparisons),
            };
            let entry = self.readers.entry(name).or_insert_with(|| Some(Vec::new()));
            match entry {
                Some(readers) if !reader.constraints.is_empty() => readers.push(reader),
                _ => *entry = None,
            }
        }
    }

    /// Returns the predicates that the stage narrows, with their readers,
    /// in the order of their names.
    ///
    /// Every reader of such a predicate constrains some column,
    /// and the readers agree on the number of columns.
    fn constrained(&self) -> Vec<(&String, &Vec<Reader>)> {
        let mut constrained: Vec<(&String, &Vec<Reader>)> = self
            .readers
            .iter()
            .filter(|(name, _)| !self.kept.contains(*name))
            .filter_map(|(name, readers)| Some((name, readers.as_ref()?)))
            .filter(|(_, readers)| {
                readers
                    .iter()
                    .all(|reader| reader.arity == readers[0].arity)
            })
            .collect();
        constrained.sort_by_key(|(name, _)| *name);
        constrained
    }
}

/// What the name of a [placeholder] begins with.
///
/// It contains a space, which no variable written in a program can,
/// so a placeholder collides with no variable of a rule.
const PLACEHOLDER_PREFIX: &str = "column ";

/// Returns the variable that stands for a reader's column in its constraints,
/// until an import's own name for the column replaces it.
fn placeholder(position: usize) -> Variable {
    Variable::universal(format!("{PLACEHOLDER_PREFIX}{position}"))
}

/// Returns what a positive body atom constrains of its columns, over their placeholders.
///
/// A constant constrains its column to equal it,
/// and a variable constrains its column by the `comparisons` of the variable.
/// An atom with named arguments constrains nothing, since its columns are not at their places.
fn constraints(atom: &Atom, comparisons: &HashMap<String, Vec<&Operation>>) -> Vec<Operation> {
    if atom.labels.is_some() {
        return Vec::new();
    }

    let mut constraints = Vec::new();
    for (position, term) in atom.terms.iter().enumerate() {
        let column = Term::variable(placeholder(position));
        match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                let substitution: Substitution = [(variable.clone(), column)].into_iter().collect();
                for operation in comparisons.get(&variable.name).into_iter().flatten() {
                    let mut operation = (*operation).clone();
                    substitution.apply(&mut operation);
                    constraints.push(operation);
                }
            }
            TermKind::Variable(_) => {}
            _ if term.is_ground() => {
                constraints.push(Operation::new(Operator::Equal, vec![column, term.clone()]));
            }
            _ => {}
        }
    }

    constraints
}

/// Returns an import with `condition` added to its `where` clause,
/// or `None` if the import's columns cannot be named.
///
/// `condition` is over the placeholders of the `arity` columns that the import keeps.
/// An import that names no columns gets a name for each column of its source.
/// The columns cannot be named if the import's `format` option is not a list of format names,
/// or if the import keeps another number of columns than `arity`.
fn narrowed(
    import: &ImportDirective,
    arity: usize,
    condition: &Operation,
) -> Option<ImportDirective> {
    let kept = kept_columns(import, arity)?;
    if kept.iter().filter(|&&kept| kept).count() != arity {
        return None;
    }

    // The import's conditions are compiled into one expression,
    // which can address only so many operands.
    let operands: usize = import
        .conditions
        .iter()
        .chain([condition])
        .map(operands)
        .sum();
    if operands >= StackProgram::OPERAND_LIMIT {
        return None;
    }

    let mut narrowed = import.clone();
    if narrowed.variables.is_empty() {
        narrowed.variables = (1..=kept.len())
            .map(|column| format!("column{column}"))
            .collect();
    }

    let names = narrowed
        .variables
        .iter()
        .zip(&kept)
        .filter(|(_, kept)| **kept)
        .map(|(name, _)| name);
    let substitution: Substitution = names
        .enumerate()
        .map(|(position, name)| {
            (
                placeholder(position),
                Term::variable(Variable::universal(name)),
            )
        })
        .collect();
    let mut condition = condition.clone();
    substitution.apply(&mut condition);
    condition.span = import.span;
    narrowed.conditions.push(condition);

    Some(narrowed)
}

/// Returns, per column of an import's source, whether the import keeps the column,
/// or `None` if that cannot be read off the directive.
///
/// The import's variables name the columns of its source, and so do the names of its `format`
/// option, of which `skip` leaves a column out.
/// An import with neither keeps the `arity` columns that its readers use.
fn kept_columns(import: &ImportDirective, arity: usize) -> Option<Vec<bool>> {
    let format = import.options.iter().find_map(|(key, value)| {
        matches!(&key.kind, TermKind::Constant(Identifier::Bare(name)) if name == "format")
            .then_some(value)
    });
    let Some(format) = format else {
        let width = match import.variables.len() {
            0 => arity,
            named => named,
        };
        return Some(vec![true; width]);
    };

    let names: Vec<&Term> = match &format.kind {
        TermKind::Tuple(terms) => terms.iter().collect(),
        _ => vec![format],
    };
    if !import.variables.is_empty() && import.variables.len() != names.len() {
        return None;
    }

    names
        .into_iter()
        .map(|name| match &name.kind {
            TermKind::Constant(Identifier::Bare(name)) => Some(name != "skip"),
            _ => None,
        })
        .collect()
}

/// The comparison operators that a reader's constraint may use.
const COMPARISONS: [Operator; 8] = [
    Operator::Equal,
    Operator::Unequal,
    Operator::ValueEqual,
    Operator::ValueUnequal,
    Operator::Greater,
    Operator::GreaterEq,
    Operator::Less,
    Operator::LessEq,
];

/// Returns, per variable, the body comparisons between a ground value and an expression over
/// that variable alone.
///
/// A comparison that calls a nondeterministic function is left out.
fn simple_comparisons(rule: &Rule) -> HashMap<String, Vec<&Operation>> {
    let mut found: HashMap<String, Vec<&Operation>> = HashMap::new();
    for literal in &rule.body {
        let Literal::Operation(operation) = literal else {
            continue;
        };
        if !COMPARISONS.contains(&operation.operator) || operation.arguments.len() != 2 {
            continue;
        }

        // The rule evaluates a nondeterministic call once per row,
        // and a copy in the import would evaluate it a second time.
        let draws = operation.arguments.iter().any(|argument| {
            argument.any_term(|term| {
                matches!(&term.kind, TermKind::Operation(call) if call.operator.is_nondeterministic())
            })
        });
        if draws {
            continue;
        }

        let (left, right) = (&operation.arguments[0], &operation.arguments[1]);
        let name = match (left.is_ground(), right.is_ground()) {
            (false, true) => single_variable(left),
            (true, false) => single_variable(right),
            _ => None,
        };
        if let Some(name) = name {
            found.entry(name).or_default().push(operation);
        }
    }

    found
}

/// Returns the universal variable that a term mentions, if it mentions exactly one,
/// however often.
///
/// The term may also mention parameters (`$x`), but no other kind of variable and no
/// aggregate.
fn single_variable(term: &Term) -> Option<String> {
    let mut aggregated = false;
    term.walk(&mut |term| aggregated |= matches!(term.kind, TermKind::Aggregate(_)));
    if aggregated {
        return None;
    }

    let mut found: Option<&str> = None;
    for variable in term.variables() {
        match variable.kind {
            VariableKind::Universal => match found {
                Some(name) if name != variable.name => return None,
                _ => found = Some(&variable.name),
            },
            VariableKind::Global => {}
            VariableKind::Existential | VariableKind::Anonymous => return None,
        }
    }

    found.map(str::to_owned)
}

/// Returns the conjunction of the conditions, or `None` if there are none.
fn conjoin(conditions: Vec<Operation>) -> Option<Operation> {
    combine(Operator::And, conditions)
}

/// Returns the disjunction of the conditions, or `None` if there are none.
fn disjoin(conditions: Vec<Operation>) -> Option<Operation> {
    combine(Operator::Or, conditions)
}

/// Combines the conditions with a binary connective into a balanced tree,
/// or returns `None` if there are none.
///
/// The tree is as deep as the logarithm of the number of conditions,
/// so that a condition of many readers does not exhaust the stack of what walks it.
fn combine(connective: Operator, mut conditions: Vec<Operation>) -> Option<Operation> {
    if conditions.len() <= 1 {
        return conditions.pop();
    }

    let right = conditions.split_off(conditions.len() / 2);
    let left = combine(connective, conditions)?;
    let right = combine(connective, right)?;
    Some(Operation::new(
        connective,
        vec![
            Term::new(TermKind::Operation(left)),
            Term::new(TermKind::Operation(right)),
        ],
    ))
}

/// Returns the number of terms in a condition that are no operations,
/// which is at least the number of operands of its compiled expression.
fn operands(condition: &Operation) -> usize {
    let mut count = 0;
    condition.walk(&mut |term: &Term| {
        if !matches!(term.kind, TermKind::Operation(_)) {
            count += 1;
        }
    });
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        model::Program,
        pipeline::{Pipeline, Stages},
    };

    /// Runs the stage over a program, and returns the text of the import directives
    /// that the stage wrote, one per line.
    fn narrowed_imports(source: &str) -> String {
        let (program, problems) = Program::parse(source);
        assert!(problems.is_empty(), "{source}: {problems:?}");
        let mut pipeline = Pipeline::new();
        let mut stages = Stages::new();
        stages.push(FilterPushdown);
        let base = pipeline.load(program.clone());
        let revision = pipeline.apply(&stages, base);
        let staged = pipeline.program(revision);

        // The revision parses back to itself.
        let (parsed, problems) = Program::parse(&staged.to_string());
        assert!(problems.is_empty(), "{staged}: {problems:?}");
        assert_eq!(parsed, staged, "{staged}");

        let written: Vec<String> = program.statements.iter().map(ToString::to_string).collect();
        staged
            .statements
            .iter()
            .map(ToString::to_string)
            .filter(|statement| !written.contains(statement))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// A constant in a reader becomes a condition of the import,
    /// which names its columns for it.
    #[test]
    fn a_constant_of_the_only_reader_becomes_a_condition() {
        let narrowed = narrowed_imports(
            "@import p from csv { resource = \"p.csv\", format = (int, int) } .\n\
             q(?a) :- p(?a, 5) .\n\
             @output q .",
        );
        assert_eq!(
            narrowed,
            "@import p(?column1, ?column2) from csv { resource = \"p.csv\", format = (int, int) } \
             where ?column2 = 5 ."
        );
    }

    /// Several readers give the disjunction of their constraints,
    /// and a comparison of a reader's variable with a ground value is a constraint too.
    #[test]
    fn several_readers_give_a_disjunction() {
        let narrowed = narrowed_imports(
            "@import p from csv { resource = \"p.csv\" } .\n\
             q(?a) :- p(?a, ?b), ?b > 3 .\n\
             r(?a) :- p(7, ?a) .\n\
             @output q, r .",
        );
        assert_eq!(
            narrowed,
            "@import p(?column1, ?column2) from csv { resource = \"p.csv\" } \
             where OR(?column2 > 3, ?column1 = 7) ."
        );
    }

    /// An import that names its columns keeps the names, and its own conditions.
    /// A reader's column is the import's column of the same place among those it keeps.
    #[test]
    fn a_condition_uses_the_names_of_the_columns_that_the_import_keeps() {
        let narrowed = narrowed_imports(
            "@import p(?x, ?y, ?z) from csv { resource = \"p.csv\", format = (int, skip, int) } \
             where ?x > 0 .\n\
             q(?a) :- p(?a, 5) .\n\
             @output q .",
        );
        assert_eq!(
            narrowed,
            "@import p(?x, ?y, ?z) from csv { resource = \"p.csv\", format = (int, skip, int) } \
             where ?x > 0, ?z = 5 ."
        );
    }

    /// The stage leaves an import alone if its predicate is protected,
    /// if a reader constrains nothing or negates it, or if a fact gives it rows too.
    #[test]
    fn an_import_whose_rows_may_all_be_read_stays_as_it_is() {
        let import = "@import p from csv { resource = \"p.csv\" } .\n";
        for rest in [
            "q(?a) :- p(?a, 5) .\n@output q, p .",
            "q(?a) :- p(?a, 5) .\nr(?a, ?b) :- p(?a, ?b) .\n@output q, r .",
            "q(?a) :- p(?a, 5) .\nr(?a) :- q(?a), ~p(?a, 6) .\n@output q, r .",
            "p(1, 5) .\nq(?a) :- p(?a, 5) .\n@output q .",
        ] {
            assert_eq!(narrowed_imports(&format!("{import}{rest}")), "", "{rest}");
        }
    }

    /// A program that declares no output protects what its rules derive,
    /// so its imports are narrowed.
    #[test]
    fn a_program_without_outputs_has_its_imports_narrowed() {
        let narrowed = narrowed_imports(
            "@import p from csv { resource = \"p.csv\" } .\n\
             q(?a) :- p(?a, 5) .",
        );
        assert!(narrowed.ends_with("where ?column2 = 5 ."), "{narrowed}");
    }

    /// An import whose `format` option is not a list of format names keeps no known columns,
    /// so it gets no condition.
    #[test]
    fn an_import_with_a_computed_format_stays_as_it_is() {
        let narrowed = narrowed_imports(
            "@parameter $formats = (int, int) .\n\
             @import p from csv { resource = \"p.csv\", format = $formats } .\n\
             q(?a) :- p(?a, 5) .\n\
             @output q .",
        );
        assert_eq!(narrowed, "");
    }
}
