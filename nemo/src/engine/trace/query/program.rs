//! The query program: the rules that compute the facts of a query's nodes.
//!
//! A node expanded by a written rule `ρ = H :- B1, …, Bn, ~N, conditions` gets the rule's
//! instances at the node, a predicate `match` over ρ's variables `ȳ` and the terms `h̄` of the
//! head that derives the node:
//!
//! ```text
//! match(ȳ, h̄) :- premise1(B1), …, premisen(Bn), ~N, conditions, h̄ = H, constraint(h̄) .
//! ```
//!
//! Each `premise` is the set of facts that the node's child may have,
//! and `constraint` is the set of facts that the node may have, if anything restricts it.
//! The node's facts are the heads of its instances, `facts(h̄) :- match(ȳ, h̄)`,
//! and a child's facts are the premises of the instances whose head the node keeps,
//! `child(Bi) :- facts(h̄), match(ȳ, h̄)`.
//! A node that is not expanded, and a listing, may have any fact of its predicate,
//! intersected with its selection if it has one.
//!
//! The program reads a predicate of the written program from the store
//! if the engine stores it whole ([whole_predicate](Engine::whole_predicate)).
//! It derives any other predicate again, under a new name,
//! from copies of the written statements that give the predicate facts,
//! and copies in turn the predicates that these read and the engine does not store whole.
//! The program has the written program's directives that give names, values and functions
//! their meaning.

use std::collections::{HashMap, HashSet};

use nemo_physical::storage::StorageValue;

use crate::{
    engine::{
        Engine,
        staging::{InputRows, QueryProgram},
        trace::query::request::{QueryTree, WrittenHead},
    },
    model::{
        Atom, Directive, Identifier, Literal, Operation, Operator, OutputDirective, Rule,
        Statement, Term, TermKind, Variable, VariableKind, Walk,
    },
    pipeline::StatementId,
};

/// The instances of a written rule at a node, as a query program writes them.
///
/// Instances at several nodes over one predicate may be written at once:
/// a *tag* column then names the node of each instance, and of each fact derived from it.
#[derive(Debug, Clone)]
pub(super) struct Instances {
    /// The predicate whose facts are the instances.
    pub(super) predicate: Identifier,
    /// The terms of an instance: its tag if it has one, the rule's variables, then the head's
    /// terms.
    terms: Vec<Term>,
    /// The variable of the tag column, if the instances are tagged.
    tag: Option<Term>,
    /// The terms of the head that derives the node, each a variable or a constant.
    head: Vec<Term>,
    /// The terms of each positive literal, in body order.
    premises: Vec<Vec<Term>>,
}

/// What restricts the facts that a node may have.
#[derive(Debug, Clone)]
pub(super) enum Constraint {
    /// The node may have the facts of this predicate.
    Facts(Identifier),
    /// Nodes over one predicate may have the facts of this predicate,
    /// whose first column tags each fact with its node.
    Tagged(Identifier),
}

/// The writer of a query program over an engine's written program.
pub(super) struct ProgramWriter<'a> {
    /// The engine whose written program the query is about.
    engine: &'a Engine,
    /// The names that the program must not give a new predicate:
    /// those of the engine's predicates, and those it gave before.
    taken: HashSet<String>,
    /// The number of names given so far.
    named: usize,
    /// For each written predicate that the program reads, by resolved name,
    /// the name under which it reads it.
    sources: HashMap<String, String>,
    /// The written predicates that the program derives again, whose statements are not copied
    /// yet.
    pending: Vec<String>,
    /// The written statements copied so far.
    copied: HashSet<StatementId>,
    /// The program's statements so far.
    statements: Vec<Statement>,
    /// The resolved names of the stored predicates that the program reads.
    stored: Vec<String>,
    /// The program's input rows.
    inputs: Vec<InputRows>,
}

impl<'a> ProgramWriter<'a> {
    /// Starts a query program over an engine's written program,
    /// with the written directives that give names, values and functions their meaning.
    pub(super) fn new(engine: &'a Engine) -> Self {
        let written = &engine
            .loaded
            .as_ref()
            .expect("a query checked for a program")
            .written;
        let statements = engine
            .pipeline
            .statements(written.revision())
            .filter(|(_, statement)| {
                matches!(
                    statement,
                    Statement::Directive(
                        Directive::Base(_)
                            | Directive::Prefix(_)
                            | Directive::Parameter(_)
                            | Directive::Type(_)
                            | Directive::Define(_)
                            | Directive::Extern(_)
                    )
                )
            })
            .map(|(_, statement)| statement.clone())
            .collect();
        let taken = engine
            .stores
            .predicates
            .keys()
            .map(String::as_str)
            .chain(written.predicates())
            .map(str::to_owned)
            .collect();

        Self {
            engine,
            taken,
            named: 0,
            sources: HashMap::new(),
            pending: Vec::new(),
            copied: HashSet::new(),
            statements,
            stored: Vec::new(),
            inputs: Vec::new(),
        }
    }

    /// Returns a new predicate name with the given role, which nothing uses yet.
    fn fresh_name(&mut self, role: &str) -> String {
        loop {
            self.named += 1;
            let name = format!("query_{role}_{}", self.named);
            if self.taken.insert(name.clone()) {
                return name;
            }
        }
    }

    /// Returns a new predicate with the given role, named by [fresh_name](Self::fresh_name).
    fn fresh(&mut self, role: &str) -> Identifier {
        Identifier::Iri(self.fresh_name(role))
    }

    /// Returns the name under which the program reads a predicate of the written program,
    /// given by its resolved name.
    ///
    /// It is the predicate itself if the engine stores it whole,
    /// and the name of a copy that derives it again otherwise.
    pub(super) fn source(&mut self, predicate: &str) -> Identifier {
        if let Some(source) = self.sources.get(predicate) {
            return Identifier::Iri(source.clone());
        }

        let source = if self.engine.whole_predicate(predicate).is_ok() {
            self.stored.push(predicate.to_owned());
            predicate.to_owned()
        } else {
            self.pending.push(predicate.to_owned());
            self.fresh_name("copy")
        };
        self.sources.insert(predicate.to_owned(), source.clone());
        Identifier::Iri(source)
    }

    /// Returns a new input predicate with the given number of columns and rows.
    pub(super) fn input(
        &mut self,
        role: &str,
        arity: usize,
        rows: Vec<Vec<StorageValue>>,
    ) -> Identifier {
        let name = self.fresh_name(role);
        self.inputs.push(InputRows {
            predicate: name.clone(),
            arity,
            rows,
        });
        Identifier::Iri(name)
    }

    /// Writes the instances of a written rule at a node,
    /// for the head with index `head`.
    ///
    /// `premises` names the set of facts that each positive literal may have, in body order,
    /// and `constraint` what restricts the facts that the node may have, if anything does.
    pub(super) fn instances(
        &mut self,
        rule: &Rule,
        head: usize,
        premises: &[Identifier],
        constraint: Option<Constraint>,
    ) -> Instances {
        let mut names = VariableNames::of(rule);
        let mut body = Vec::with_capacity(rule.body.len() + 1);
        let mut terms_of_premises = Vec::new();
        let mut variables: Vec<Variable> = Vec::new();

        let mut premise = premises.iter();
        for literal in &rule.body {
            match literal {
                Literal::Positive(atom) => {
                    let terms: Vec<Term> = self
                        .engine
                        .translation
                        .positional(atom)
                        .into_iter()
                        .map(|term| names.name_anonymous(term))
                        .collect();
                    note_variables(&mut variables, &terms);
                    let predicate = premise
                        .next()
                        .expect("every positive literal has a premise")
                        .clone();
                    body.push(Literal::Positive(Atom::new(predicate, terms.clone())));
                    terms_of_premises.push(terms);
                }
                Literal::Negative(atom) => {
                    let predicate = self.source(&self.resolve(&atom.predicate));
                    let terms = self.engine.translation.positional(atom);
                    body.push(Literal::Negative(Atom::new(predicate, terms)));
                }
                Literal::Operation(_) => body.push(literal.clone()),
            }
        }

        // The head's terms become variables, assigned where they are not variables already.
        let mut head_terms = Vec::new();
        for term in self.engine.translation.positional(&rule.head[head]) {
            match &term.kind {
                TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                    note_variables(&mut variables, std::slice::from_ref(&term));
                    head_terms.push(term);
                }
                _ => {
                    let variable = Term::variable(names.fresh("head"));
                    body.push(Literal::Operation(Operation::new(
                        Operator::Equal,
                        vec![variable.clone(), term],
                    )));
                    head_terms.push(variable);
                }
            }
        }
        let mut tag = None;
        match constraint {
            Some(Constraint::Facts(facts)) => {
                body.push(Literal::Positive(Atom::new(facts, head_terms.clone())));
            }
            Some(Constraint::Tagged(facts)) => {
                let variable = Term::variable(names.fresh("node"));
                let mut terms = vec![variable.clone()];
                terms.extend(head_terms.iter().cloned());
                body.push(Literal::Positive(Atom::new(facts, terms)));
                tag = Some(variable);
            }
            None => {}
        }

        let mut terms: Vec<Term> = tag.iter().cloned().collect();
        terms.extend(variables.into_iter().map(Term::variable));
        terms.extend(head_terms.iter().cloned());
        let predicate = self.fresh("match");
        self.rule(Atom::new(predicate.clone(), terms.clone()), body);

        Instances {
            predicate,
            terms,
            tag,
            head: head_terms,
            premises: terms_of_premises,
        }
    }

    /// Writes the facts of the node whose instances these are: the heads of the instances,
    /// after their tags if they are tagged.
    pub(super) fn heads(&mut self, instances: &Instances, role: &str) -> Identifier {
        let predicate = self.fresh(role);
        let mut terms: Vec<Term> = instances.tag.iter().cloned().collect();
        terms.extend(instances.head.iter().cloned());
        self.rule(
            Atom::new(predicate.clone(), terms),
            vec![instances_literal(instances)],
        );
        predicate
    }

    /// Writes the facts of a node's child at the positive literal with index `premise`:
    /// the premises of the node's instances, after their tags if they are tagged,
    /// or of those instances only whose head is in `kept` if given.
    pub(super) fn premises(
        &mut self,
        instances: &Instances,
        premise: usize,
        kept: Option<&Identifier>,
        role: &str,
    ) -> Identifier {
        let predicate = self.fresh(role);
        let mut body = Vec::with_capacity(2);
        if let Some(kept) = kept {
            body.push(Literal::Positive(Atom::new(
                kept.clone(),
                instances.head.clone(),
            )));
        }
        body.push(instances_literal(instances));
        let mut terms: Vec<Term> = instances.tag.iter().cloned().collect();
        terms.extend(instances.premises[premise].iter().cloned());
        self.rule(Atom::new(predicate.clone(), terms), body);
        predicate
    }

    /// Writes the facts of `source` with the given number of columns,
    /// intersected with those of `constraint` if given.
    pub(super) fn facts(
        &mut self,
        source: Identifier,
        arity: usize,
        constraint: Option<Identifier>,
        role: &str,
    ) -> Identifier {
        let predicate = self.fresh(role);
        let columns: Vec<Term> = (0..arity)
            .map(|column| Term::variable(Variable::universal(format!("column_{column}"))))
            .collect();
        let mut body = vec![Literal::Positive(Atom::new(source, columns.clone()))];
        if let Some(constraint) = constraint {
            body.push(Literal::Positive(Atom::new(constraint, columns.clone())));
        }
        self.rule(Atom::new(predicate.clone(), columns), body);
        predicate
    }

    /// Marks a predicate of the program as an output, which the pipeline stages keep whole.
    pub(super) fn output(&mut self, predicate: &Identifier) {
        self.statements
            .push(Statement::Directive(Directive::Output(OutputDirective {
                predicates: vec![predicate.clone()],
                span: None,
            })));
    }

    /// Returns the program, with the copies of the written statements that it needs.
    pub(super) fn finish(mut self) -> QueryProgram {
        while let Some(predicate) = self.pending.pop() {
            self.copy_statements_of(&predicate);
        }

        QueryProgram {
            statements: self.statements,
            stored: self.stored,
            inputs: self.inputs,
        }
    }

    /// Adds a rule.
    fn rule(&mut self, head: Atom, body: Vec<Literal>) {
        self.statements
            .push(Statement::Rule(Rule::new(vec![head], body)));
    }

    /// Copies the written statements that give a predicate facts or declare it,
    /// under the name of the predicate's copy.
    ///
    /// Every predicate that a copied statement reads is read as [source](Self::source) gives
    /// it.
    /// A head of a copied rule over another predicate gets a name of its own,
    /// so that the copy never derives into a stored predicate.
    fn copy_statements_of(&mut self, predicate: &str) {
        let written = &self
            .engine
            .loaded
            .as_ref()
            .expect("a query checked for a program")
            .written;
        let statements: Vec<(StatementId, Statement)> = self
            .engine
            .pipeline
            .statements(written.revision())
            .map(|(id, statement)| (id, statement.clone()))
            .collect();
        for (id, statement) in statements {
            if self.copied.contains(&id) || !self.gives_facts(&statement, predicate) {
                continue;
            }

            self.copied.insert(id);
            let copy = self.copied_statement(statement);
            self.statements.push(copy);
        }
    }

    /// Returns whether a written statement gives a predicate facts or declares it.
    fn gives_facts(&self, statement: &Statement, predicate: &str) -> bool {
        let names = |identifier: &Identifier| self.resolve(identifier) == predicate;
        match statement {
            Statement::Fact(fact) => names(&fact.predicate),
            Statement::Rule(rule) => rule.head.iter().any(|atom| names(&atom.predicate)),
            Statement::Directive(Directive::Import(import)) => names(&import.predicate),
            Statement::Directive(Directive::Declare(declare)) => names(&declare.predicate),
            Statement::Directive(Directive::Input(input)) => names(&input.predicate),
            Statement::Directive(_) => false,
        }
    }

    /// Returns a written statement with the names of its predicates as the program reads and
    /// derives them.
    fn copied_statement(&mut self, mut statement: Statement) -> Statement {
        match &mut statement {
            Statement::Fact(fact) => fact.predicate = self.written_head(&fact.predicate),
            Statement::Rule(rule) => {
                for atom in &mut rule.head {
                    atom.predicate = self.written_head(&atom.predicate);
                }
                for literal in &mut rule.body {
                    if let Literal::Positive(atom) | Literal::Negative(atom) = literal {
                        atom.predicate = self.source(&self.resolve(&atom.predicate));
                    }
                }
            }
            Statement::Directive(Directive::Import(import)) => {
                import.predicate = self.written_head(&import.predicate);
                for atom in &mut import.bindings {
                    atom.predicate = self.source(&self.resolve(&atom.predicate));
                }
            }
            Statement::Directive(Directive::Declare(declare)) => {
                declare.predicate = self.written_head(&declare.predicate);
            }
            Statement::Directive(Directive::Input(input)) => {
                input.predicate = self.written_head(&input.predicate);
            }
            Statement::Directive(_) => {}
        }

        statement
    }

    /// Returns the name under which a copied statement gives a written predicate facts:
    /// the predicate's copy if the program derives it again,
    /// and a name of its own otherwise, which nothing reads.
    fn written_head(&mut self, identifier: &Identifier) -> Identifier {
        let predicate = self.resolve(identifier);
        match self.sources.get(&predicate) {
            Some(source) if *source != predicate => Identifier::Iri(source.clone()),
            _ => self.fresh("unread"),
        }
    }

    /// Returns the resolved name of a predicate of the written program.
    fn resolve(&self, identifier: &Identifier) -> String {
        self.engine.translation.resolved_name(identifier)
    }
}

/// A query program, with the predicate that holds the facts of each node that it computes.
pub(super) struct WrittenQuery {
    /// The program.
    pub(super) program: QueryProgram,
    /// The predicate that holds the facts of each node,
    /// in the order of the nodes that the program was written for.
    pub(super) facts: Vec<Identifier>,
}

/// What the bottom-up pass over a tree writes for each node, by node.
struct PossibleFacts {
    /// The predicate that holds the facts that the node may have.
    possible: Vec<Identifier>,
    /// The instances that derive the node's possible facts, if a rule expands the node.
    instances: Vec<Option<Instances>>,
}

/// Returns the query program of a tree whose shape is fixed,
/// with the predicate that holds each node's facts, by node.
///
/// The nodes' possible facts are written bottom-up, so that each node is restricted by its
/// subtree and its selection.
/// The facts that take part in a derivation of the root's facts are then written top-down:
/// the root has its possible facts, and a child has the premises of the instances whose head
/// its parent keeps.
/// A listing has the possible facts of its negated predicate.
pub(super) fn tree_program(engine: &Engine, tree: &QueryTree) -> WrittenQuery {
    let mut writer = ProgramWriter::new(engine);
    let possible = writer.possible_facts(tree);
    let facts = writer.node_facts(tree, &possible);
    for predicate in &facts {
        writer.output(predicate);
    }

    WrittenQuery {
        program: writer.finish(),
        facts,
    }
}

impl ProgramWriter<'_> {
    /// Writes the facts that each node of a tree may have, bottom-up.
    ///
    /// A node that no rule expands may have the facts of its predicate that its selection
    /// keeps, and an expanded node the heads of the instances over its children's possible
    /// facts that its selection keeps.
    fn possible_facts(&mut self, tree: &QueryTree) -> PossibleFacts {
        let count = tree.nodes.len();

        // A child comes after its parent among the nodes, so the reverse order is bottom-up.
        let mut possible: Vec<Option<Identifier>> = vec![None; count];
        let mut instances: Vec<Option<Instances>> = vec![None; count];
        for index in (0..count).rev() {
            let node = &tree.nodes[index];
            let selection = node
                .selection
                .clone()
                .map(|rows| self.input("selection", node.arity, rows));
            let Some(WrittenHead { statement, head }) = node.expanded else {
                let source = self.source(&node.predicate);
                possible[index] = Some(match selection {
                    Some(selection) => self.facts(source, node.arity, Some(selection), "possible"),
                    None => source,
                });
                continue;
            };

            let Statement::Rule(rule) = self.engine.pipeline.statement(statement) else {
                unreachable!("a query expands nodes by rules")
            };
            let premises: Vec<Identifier> = node
                .children
                .iter()
                .filter(|&&child| !tree.nodes[child].listing)
                .map(|&child| {
                    possible[child]
                        .clone()
                        .expect("a child's possible facts are written before its parent's")
                })
                .collect();
            let written = self.instances(rule, head, &premises, selection.map(Constraint::Facts));
            possible[index] = Some(self.heads(&written, "possible"));
            instances[index] = Some(written);
        }

        PossibleFacts {
            possible: possible
                .into_iter()
                .map(|possible| possible.expect("every node's possible facts are written"))
                .collect(),
            instances,
        }
    }

    /// Writes the facts of each node of a tree that take part in a derivation of the root's
    /// facts, top-down, and returns the predicate that holds them, by node.
    fn node_facts(&mut self, tree: &QueryTree, possible: &PossibleFacts) -> Vec<Identifier> {
        let count = tree.nodes.len();

        // A parent comes before its children among the nodes, so the order is top-down.
        let mut facts: Vec<Option<Identifier>> = vec![None; count];
        let root = possible.possible[0].clone();
        facts[0] = Some(self.facts(root, tree.nodes[0].arity, None, "facts"));
        for index in 0..count {
            let node = &tree.nodes[index];
            let parent = facts[index]
                .clone()
                .expect("a node's facts are written before its children's");
            let mut premise = 0;
            for &child in &node.children {
                let child_facts = if tree.nodes[child].listing {
                    let listed = possible.possible[child].clone();
                    self.facts(listed, tree.nodes[child].arity, None, "facts")
                } else {
                    let written = possible.instances[index]
                        .as_ref()
                        .expect("an expanded node has instances");
                    premise += 1;
                    self.premises(written, premise - 1, Some(&parent), "facts")
                };
                facts[child] = Some(child_facts);
            }
        }

        facts
            .into_iter()
            .map(|facts| facts.expect("every node's facts are written"))
            .collect()
    }
}

/// Returns the query program that computes the facts of a tree's listings,
/// with the predicate that holds the facts of each, in the order of `listings`.
pub(super) fn listing_program(
    engine: &Engine,
    tree: &QueryTree,
    listings: &[usize],
) -> WrittenQuery {
    let mut writer = ProgramWriter::new(engine);
    let mut facts = Vec::with_capacity(listings.len());
    for &listing in listings {
        let node = &tree.nodes[listing];
        let source = writer.source(&node.predicate);
        let listed = writer.facts(source, node.arity, None, "facts");
        writer.output(&listed);
        facts.push(listed);
    }

    WrittenQuery {
        program: writer.finish(),
        facts,
    }
}

/// Adds the universal variables of some terms to `variables`, each once,
/// in the order of their first mention.
fn note_variables(variables: &mut Vec<Variable>, terms: &[Term]) {
    for term in terms {
        term.walk(&mut |term: &Term| {
            if let TermKind::Variable(variable) = &term.kind
                && variable.kind == VariableKind::Universal
                && !variables.contains(variable)
            {
                variables.push(variable.clone());
            }
        });
    }
}

/// Returns the literal that reads the instances of a node.
fn instances_literal(instances: &Instances) -> Literal {
    Literal::Positive(Atom::new(
        instances.predicate.clone(),
        instances.terms.clone(),
    ))
}

/// The variable names of a rule, from which the names that a query program adds differ.
struct VariableNames {
    /// The names in use.
    taken: HashSet<String>,
    /// The number of names given so far.
    named: usize,
}

impl VariableNames {
    /// Returns the names of a rule's variables.
    fn of(rule: &Rule) -> Self {
        let mut taken = HashSet::new();
        rule.walk(&mut |term: &Term| {
            if let TermKind::Variable(variable) = &term.kind {
                taken.insert(variable.name.clone());
            }
        });

        Self { taken, named: 0 }
    }

    /// Returns a new universal variable with the given role.
    fn fresh(&mut self, role: &str) -> Variable {
        loop {
            self.named += 1;
            let name = format!("query_{role}_{}", self.named);
            if self.taken.insert(name.clone()) {
                return Variable::universal(name);
            }
        }
    }

    /// Returns a term with each anonymous variable in it replaced by a new universal one,
    /// so that the premise it is in can be a head.
    fn name_anonymous(&mut self, mut term: Term) -> Term {
        term.walk_mut(&mut |term: &mut Term| {
            if let TermKind::Variable(variable) = &term.kind
                && variable.kind == VariableKind::Anonymous
            {
                *term = Term::variable(self.fresh("anonymous"));
            }
        });

        term
    }
}
