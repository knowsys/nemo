//! Transformations that an embedder adds to the engine's: they run after the program is linked,
//! at every load, and again over the whole program at every extension.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use nemo::{
    codes,
    engine::{Engine, PredicateRole},
    model::{
        Atom, Directive, DirectiveOption, Fact, Identifier, ImportDirective, Literal, Rule,
        Statement, Term, TermKind, Variable, Walk,
    },
    pipeline::{
        Commit, Justification, ProofDag, ProofNode, RecoveryContext, StatementId, Transformation,
        Transformations,
    },
    telemetry::Recorder,
    trace::query::{
        EntriesQuery, EntryQuery, QueryChildren, QueryNode, TableEntriesForTreeNodesQuery,
        TreeForTableQuery,
    },
};

use crate::common::{arities, extend, parse, roles, rows};

/// Appends a transformation to the engine's transformations.
fn push_transformation(engine: &mut Engine, transformation: impl Transformation + 'static) {
    let mut transformations = engine.program_transformations().clone();
    transformations.push(transformation);
    engine
        .set_program_transformations(transformations)
        .expect("the transformations are set");
}

/// A transformation noting, per run, how many statements it sees.
///
/// It rewrites nothing.
struct Observe {
    /// Per run, the number of statements.
    seen: Arc<Mutex<Vec<usize>>>,
}

impl Transformation for Observe {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        "observe"
    }

    fn apply(&self, commit: &mut Commit<'_>) {
        self.seen
            .lock()
            .expect("no test thread panicked holding the lock")
            .push(commit.ids().len());
    }

    fn recover_proof(&self, _: &(), proof: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        proof.clone()
    }
}

#[test]
fn an_added_transformation_runs_at_load_and_over_extensions() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut engine = Engine::new();
    push_transformation(&mut engine, Observe { seen: seen.clone() });
    engine
        .set_program(parse(
            "noise(1) . keep(2) . out(?x) :- noise(?x) . out(?x) :- keep(?x) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    extend(&mut engine, "noise(3) . keep(4) .").expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(rows(&mut engine, "out"), ["1", "2", "3", "4"]);

    // The transformation runs over the loaded program, and again over it with the extension.
    assert_eq!(
        *seen
            .lock()
            .expect("no test thread panicked holding the lock"),
        [4, 6]
    );
}

/// A name identifies a transformation, so the list refuses a second transformation of a name,
/// such as a transformation of the user's own named like one of the engine's.
#[test]
#[should_panic(expected = "a transformation named `observe` already")]
fn a_transformation_list_refuses_a_second_transformation_of_a_name() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut engine = Engine::new();
    push_transformation(&mut engine, Observe { seen: seen.clone() });
    push_transformation(&mut engine, Observe { seen });
}

/// A transformation of a given name that changes nothing.
struct Named(&'static str);

impl Transformation for Named {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        self.0
    }

    fn apply(&self, _: &mut Commit<'_>) {}

    fn recover_proof(&self, _: &(), proof: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        proof.clone()
    }
}

/// The engine tells its own transformations from added ones by their names, so the list refuses an
/// added transformation with one of them:
/// those of the two transformations that run before the list,
/// and those of its first transformations, also once such a transformation is removed.
#[test]
fn a_transformation_list_refuses_the_names_of_the_engines_transformations() {
    for name in [
        "parameters",
        "fold",
        "unused",
        "sparql",
        "filter",
        "projection",
    ] {
        let refused = std::panic::catch_unwind(|| {
            let mut transformations = Engine::new().program_transformations().clone();
            transformations.remove(name);
            transformations.push(Named(name));
        })
        .expect_err("the name is refused");
        let message = refused
            .downcast_ref::<String>()
            .expect("the panic has a message");
        assert!(
            message.contains(&format!("the transformation name `{name}` is reserved")),
            "{message}"
        );
    }

    let mut engine = Engine::new();
    push_transformation(&mut engine, Named("mine"));
    assert_eq!(
        engine.program_transformations().names(),
        ["unused", "sparql", "filter", "projection", "mine"]
    );

    // A list made apart from the engine's has no reserved names,
    // so the engine refuses a transformation of it that only has the name of one of its own.
    let refused = std::panic::catch_unwind(|| {
        let mut transformations = Transformations::new();
        transformations.push(Named("sparql"));
        Engine::new()
            .set_program_transformations(transformations)
            .expect("the engine has no program");
    })
    .expect_err("the transformation is refused");
    let message = refused
        .downcast_ref::<String>()
        .expect("the panic has a message");
    assert!(
        message.contains("has the name of one of the engine's own transformations"),
        "{message}"
    );
}

#[test]
fn the_engines_own_transformations_take_neighbours() {
    let mut engine = Engine::new();
    assert_eq!(
        engine.program_transformations().names(),
        ["unused", "sparql", "filter", "projection"]
    );
    let mut transformations = engine.program_transformations().clone();
    transformations.insert_before(
        "sparql",
        Observe {
            seen: Arc::new(Mutex::new(Vec::new())),
        },
    );
    engine
        .set_program_transformations(transformations)
        .expect("the engine has no program");
    assert_eq!(
        engine.program_transformations().names(),
        ["unused", "observe", "sparql", "filter", "projection"]
    );
}

/// Dropping the facts of a predicate is an edit before the load: what
/// the engine loads is the program, and every result refers to it.
#[test]
fn an_edit_before_the_load_is_the_program() {
    let mut program = parse("noise(1) . keep(2) . out(?x) :- noise(?x) . out(?x) :- keep(?x) .");
    let noise = Identifier::bare("noise");
    program
        .statements
        .retain(|statement| !matches!(statement, Statement::Fact(fact) if fact.predicate == noise));
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "out"), ["2"]);

    let fact = Fact::parse("out(2) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let rule = response
        .proof(0)
        .and_then(|proof| proof.rule())
        .expect("a derived fact");

    // The edited program's third statement: its ids are positions in
    // what was loaded.
    assert_eq!(rule.rule, 2);
    assert_eq!(rule.text, "out(?x) :- keep(?x) .");
}

/// The name that the splitting transformations give the first two literals of the tests' long rule,
/// `e(?x, ?y), e(?y, ?z)`.
const PART: &str = "part_406b99e5";

/// What one application of a splitting transformation did.
#[derive(Debug, Default)]
struct Splits {
    /// The names of the predicates that the application made, in order.
    names: Vec<String>,
    /// For each rule that replaces a split rule, the split rule.
    written: HashMap<StatementId, StatementId>,
}

/// Splits every long rule body of a commit whose first two literals are positive:
/// they become a rule of their own, which defines a new predicate over their variables,
/// and the rule reads that predicate in their place.
fn split_bodies(commit: &mut Commit<'_>) -> Splits {
    let mut splits = Splits::default();
    for id in commit.ids() {
        let Statement::Rule(rule) = commit.statement(id).clone() else {
            continue;
        };
        let [
            first @ Literal::Positive(_),
            second @ Literal::Positive(_),
            rest @ ..,
        ] = rule.body.as_slice()
        else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }

        let mut variables: Vec<Variable> = Vec::new();
        for variable in first.variables().into_iter().chain(second.variables()) {
            if !variables.contains(variable) {
                variables.push(variable.clone());
            }
        }
        let name = commit.fresh("part", &format!("{first}, {second}"));
        splits.names.push(name.to_string());
        let part = Atom::new(name, variables.into_iter().map(Term::variable));
        let definition = Rule::new(vec![part.clone()], vec![first.clone(), second.clone()]);
        let mut body = vec![Literal::Positive(part)];
        body.extend(rest.iter().cloned());

        let replacing = commit.replace(
            id,
            Statement::Rule(Rule {
                body,
                ..rule.clone()
            }),
        );
        commit.add(Statement::Rule(definition), replacing);
        splits.written.insert(replacing, id);
    }

    splits
}

/// Returns a proof over a program that [split_bodies] wrote as a proof over the program that it
/// read.
///
/// A node of a rule that replaces a split rule becomes a node of the split rule:
/// the premises of its first premise, which is a fact of the new predicate,
/// take that premise's place.
fn recover_splits(splits: &Splits, proof: &ProofDag, context: &RecoveryContext<'_>) -> ProofDag {
    context.recover_node_by_node(proof, |id, recovered| {
        let original = recovered.original();
        let node = original.node(id);
        let Justification::Derived(instance) = &node.justification else {
            return None;
        };
        let &written = splits.written.get(&instance.statement)?;

        let Some((&part, rest)) = instance.premises.split_first() else {
            unreachable!("the rules in the tests aggregate nothing")
        };
        let Justification::Derived(definition) = &original.node(part).justification else {
            unreachable!("only its definition derives a new predicate")
        };
        let mut assignment = definition.assignment_by_variable();
        assignment.extend(instance.assignment_by_variable());
        let premises = definition
            .premises
            .iter()
            .chain(rest)
            .map(|&premise| recovered.image(premise))
            .collect();

        Some(ProofNode {
            predicate: node.predicate.clone(),
            cells: node.cells.clone(),
            justification: Justification::Derived(context.statement_instance(
                written,
                &assignment,
                premises,
                Some(instance),
            )),
        })
    })
}

/// A transformation splitting long rule bodies, as [split_bodies] does.
struct SplitBodies;

impl Transformation for SplitBodies {
    type TransformationRecord = Splits;

    fn name(&self) -> &'static str {
        "split-bodies"
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Splits {
        split_bodies(commit)
    }

    fn recover_proof(
        &self,
        splits: &Splits,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        recover_splits(splits, proof, context)
    }
}

/// A transformation splitting long rule bodies, as [split_bodies] does,
/// which notes the names in every record that it is given back.
struct RecordedSplit {
    /// The names of the records given back so far, in order.
    given_back: Arc<Mutex<Vec<Vec<String>>>>,
}

impl Transformation for RecordedSplit {
    type TransformationRecord = Splits;

    fn name(&self) -> &'static str {
        "recorded-split"
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Splits {
        split_bodies(commit)
    }

    fn recover_proof(
        &self,
        splits: &Splits,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        self.given_back
            .lock()
            .expect("no test thread panicked holding the lock")
            .push(splits.names.clone());
        recover_splits(splits, proof, context)
    }
}

/// A transformation recovers a proof with the record of the application that wrote the program.
/// An extension runs the transformation again over the whole program,
/// and the new application's record covers the loaded rules and the extension's.
#[test]
fn a_transformation_recovers_a_proof_with_the_record_of_its_application() {
    let given_back = Arc::new(Mutex::new(Vec::new()));
    let mut engine = Engine::new();
    push_transformation(
        &mut engine,
        RecordedSplit {
            given_back: given_back.clone(),
        },
    );
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let fact = Fact::parse("p(1) .").expect("the fact parses");
    engine.trace(&[fact]).expect("tracing answers");
    let taken = std::mem::take(
        &mut *given_back
            .lock()
            .expect("no test thread panicked holding the lock"),
    );
    assert_eq!(taken, [[PART]]);

    extend(&mut engine, "q(?x) :- p(?x), e(?x, ?y), f(?z) .").expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let fact = Fact::parse("q(1) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let taken = std::mem::take(
        &mut *given_back
            .lock()
            .expect("no test thread panicked holding the lock"),
    );
    assert_eq!(taken, [[PART, "part_17bbf584"]]);

    // The proof names written rules and their literals only.
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof.rule().expect("a derived fact");
    assert_eq!(rule.text, "q(?x) :- p(?x), e(?x, ?y), f(?z) .");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["p(1)", "e(1, 2)", "f(3)"]);
    let inner = proof.premises().next().expect("a first premise");
    let rule = inner.rule().expect("a derived fact");
    assert_eq!(rule.text, "p(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .");
}

#[test]
fn a_folded_rule_traces_as_written() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, SplitBodies);
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["1"]);

    let fact = Fact::parse("p(1) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof.rule().expect("a derived fact");
    assert_eq!(rule.text, "p(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .");
    assert_eq!(rule.rule, 3, "the rule is the fourth written statement");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["e(1, 2)", "e(2, 3)", "f(3)"]);

    // The variable the fold kept to itself comes back from its rule.
    let bindings: Vec<String> = proof
        .derivation()
        .expect("a derived fact")
        .assignment
        .iter()
        .map(|binding| format!("{}={}", binding.variable, binding.value))
        .collect();
    assert_eq!(bindings, ["?x=1", "?y=2", "?z=3"]);
    assert!(
        !serde_json::to_string(&response)
            .expect("the response serializes")
            .contains(PART),
        "the folded predicate stays hidden"
    );
}

/// The total that telemetry reports for a run is the engine's number of derived facts,
/// which leaves out the rows of a predicate that a transformation made.
#[test]
fn telemetry_counts_the_derived_facts_of_the_written_program() {
    let recorder = Arc::new(Recorder::new());
    let mut engine = Engine::new();
    push_transformation(&mut engine, SplitBodies);
    engine.set_telemetry(recorder.clone());
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // The folded predicate holds one row beside the one fact of `p`.
    assert_eq!(engine.derived_fact_count(), 1);
    let snapshot: serde_json::Value =
        serde_json::from_str(&recorder.snapshot_json()).expect("the snapshot is JSON");
    assert_eq!(snapshot["derived"], 1, "{snapshot}");
}

#[test]
fn queries_over_a_folded_rule_name_the_written_rule() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, SplitBodies);
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . e(5, 6) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // A tree query expands the written rule; the folded predicate never
    // shows, and its premises stand at the written literals.
    let response = engine
        .tree_for_table(TreeForTableQuery {
            predicate: "p".into(),
            table_entries: None,
        })
        .expect("the query answers");
    let json = serde_json::to_string(&response).expect("the response serializes");
    assert!(!json.contains(PART), "the folded predicate shows: {json}");
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose a rule");
    let facts = |index: usize| -> Vec<String> {
        let node = &expansion.children[index];
        node.table_entries
            .entries
            .iter()
            .map(|entry| format!("{}({})", node.predicate, entry.term_tuple.join(", ")))
            .collect()
    };
    assert_eq!(expansion.rule.id, 4);
    assert_eq!(facts(0), ["e(1, 2)"]);
    assert_eq!(facts(1), ["e(2, 3)"]);
    assert_eq!(facts(2), ["f(3)"]);
}

#[test]
fn the_listings_name_the_written_predicates_only() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, SplitBodies);
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(
        arities(&engine),
        [("e".into(), 2), ("f".into(), 1), ("p".into(), 1)]
    );
    assert_eq!(
        roles(&engine),
        [
            ("e".into(), PredicateRole::Intensional),
            ("f".into(), PredicateRole::Intensional),
            ("p".into(), PredicateRole::Intensional),
        ]
    );
    let refusal = engine
        .rows(PART)
        .expect_err("the folded predicate is hidden");
    assert_eq!(refusal.code(), codes::UNKNOWN_PREDICATE);

    // The folded predicate's row counts toward neither figure.
    assert_eq!(
        (engine.input_fact_count(), engine.derived_fact_count()),
        (3, 1)
    );
}

/// A transformation replacing the rule of `event` by an import of what it
/// derives.
///
/// Its record is the rule that it replaced, if it replaced one.
struct Precomputed;

impl Transformation for Precomputed {
    type TransformationRecord = Option<StatementId>;

    fn name(&self) -> &'static str {
        "precomputed"
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Option<StatementId> {
        let event = Identifier::bare("event");
        let mut replaced = None;
        for id in commit.ids() {
            if matches!(commit.statement(id), Statement::Rule(rule) if rule.head[0].predicate == event)
            {
                let import = ImportDirective::new(
                    event.clone(),
                    Identifier::bare("csv"),
                    vec![DirectiveOption::term(
                        "resource",
                        Term::string("events.csv"),
                    )],
                );
                commit.replace(id, Statement::Directive(Directive::Import(import)));
                replaced = Some(id);
            }
        }

        replaced
    }

    /// A row of the import becomes a fact of the replaced rule,
    /// whose positive literals become facts of the input under the row's values.
    fn recover_proof(
        &self,
        replaced: &Option<StatementId>,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        let Some(written) = *replaced else {
            return proof.clone();
        };
        let Statement::Rule(rule) = context.statement(written) else {
            unreachable!("the transformation replaces a rule")
        };

        context.recover_node_by_node(proof, |id, recovered| {
            let node = recovered.original().node(id);
            if !matches!(node.justification, Justification::Input) || node.predicate != "event" {
                return None;
            }

            let assignment = rule.head[0]
                .terms
                .iter()
                .zip(&node.cells)
                .filter_map(|(term, cell)| match &term.kind {
                    TermKind::Variable(variable) => Some((variable.clone(), cell.clone())),
                    _ => None,
                })
                .collect();
            let premises = rule
                .body
                .iter()
                .filter_map(|literal| match literal {
                    Literal::Positive(atom) => Some(atom),
                    _ => None,
                })
                .map(|atom| recovered.add(context.input_fact(atom, &assignment)))
                .collect();

            Some(ProofNode {
                predicate: node.predicate.clone(),
                cells: node.cells.clone(),
                justification: Justification::Derived(context.statement_instance(
                    written,
                    &assignment,
                    premises,
                    None,
                )),
            })
        })
    }
}

#[test]
fn a_rule_a_transformation_replaces_by_an_import_stays_derived_and_whole() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, Precomputed);
    engine
        .register_resource("events.csv", b"1,2\n3,4\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "source(1, 2) . source(3, 4) .\n\
             event(?e, ?n) :- source(?e, ?n) .\n\
             kind(?n) :- event(_, ?n) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // `kind` reads one column of `event`, and the import still stores
    // both: the user derives `event`.
    assert_eq!(rows(&mut engine, "event"), ["1,2", "3,4"]);
    assert_eq!(rows(&mut engine, "kind"), ["2", "4"]);
    assert_eq!(
        roles(&engine),
        [
            ("event".into(), PredicateRole::Intensional),
            ("kind".into(), PredicateRole::Intensional),
            ("source".into(), PredicateRole::Intensional),
        ]
    );

    // What the import stored for `event` counts as derived.
    assert_eq!(
        (engine.input_fact_count(), engine.derived_fact_count()),
        (2, 4)
    );
}

/// A transformation that applies another only to a program without `@output` directives,
/// so that an extension that adds one changes how the loaded program is rewritten.
struct UnlessOutput<T>(T);

impl<T> Transformation for UnlessOutput<T>
where
    T: Transformation,
{
    type TransformationRecord = Option<T::TransformationRecord>;

    fn name(&self) -> &'static str {
        self.0.name()
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Option<T::TransformationRecord> {
        let outputs = commit.ids().into_iter().any(|id| {
            matches!(
                commit.statement(id),
                Statement::Directive(Directive::Output(_))
            )
        });
        if outputs {
            return None;
        }

        Some(self.0.apply(commit))
    }

    fn recover_proof(
        &self,
        record: &Option<T::TransformationRecord>,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        match record {
            Some(record) => self.0.recover_proof(record, proof, context),
            None => proof.clone(),
        }
    }
}

/// An extension that changes what a transformation makes of a loaded rule derives that rule's facts
/// again, and drops what only the rewritten rule and its new predicate derived.
#[test]
fn an_extension_that_changes_a_rewrite_derives_its_facts_again() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, UnlessOutput(SplitBodies));
    engine
        .set_program(parse(
            "e(1, 2) . e(2, 3) . f(3) .\np(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let fact = || Fact::parse("p(1) .").expect("the fact parses");
    let response = engine.trace(&[fact()]).expect("tracing answers");
    let step = |response: &nemo::trace::TraceResponse| {
        let proof = response.proof(0).expect("the fact holds");
        proof.derivation().expect("a rule derived the fact").step
    };
    let split_at = step(&response);
    assert_eq!(engine.derived_fact_count(), 1);

    // With an output, the transformation leaves the rule as written.
    extend(&mut engine, "@output p .").expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(rows(&mut engine, "p"), ["1"]);
    let response = engine.trace(&[fact()]).expect("tracing answers");
    assert!(
        step(&response) > split_at,
        "the written rule derived the fact again"
    );
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["e(1, 2)", "e(2, 3)", "f(3)"]);
    assert_eq!(engine.derived_fact_count(), 1);
}

/// An extension after which a transformation no longer replaces a rule by an import rebuilds the
/// import's predicate: its rows are dropped, the rule derives it,
/// and what was derived from the import's rows is derived again.
#[test]
fn an_extension_that_drops_an_import_rebuilds_its_predicate() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, UnlessOutput(Precomputed));
    engine
        .register_resource("events.csv", b"1,2\n3,4\n5,6\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "source(1, 2) . source(3, 4) .\n\
             event(?e, ?n) :- source(?e, ?n) .\n\
             kind(?n) :- event(_, ?n) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // The import stored three events, one more than the rule derives.
    assert_eq!(rows(&mut engine, "event"), ["1,2", "3,4", "5,6"]);
    assert_eq!(rows(&mut engine, "kind"), ["2", "4", "6"]);

    extend(&mut engine, "@output kind .").expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(rows(&mut engine, "event"), ["1,2", "3,4"]);
    assert_eq!(rows(&mut engine, "kind"), ["2", "4"]);
}

/// A transformation that narrows the rule of `r` to the facts that start at `a`,
/// which is all that the protected `out` reads of `r`.
///
/// It does not say that it keeps `r` whole,
/// so the engine takes the stored facts of `r` for a part of its facts.
/// Its record is the narrowed rule and the written rule, if it narrowed one.
struct NarrowedStart {
    /// The rule that takes the place of the rule of `r`.
    narrowed: &'static str,
}

/// The transformation that narrows the rule of `r` to the pairs of `e` that start at `a`.
const NARROWED_TO_PAIRS_FROM_A: NarrowedStart = NarrowedStart {
    narrowed: "r(a, ?y) :- e(a, ?y) .",
};

impl Transformation for NarrowedStart {
    type TransformationRecord = Option<(StatementId, StatementId)>;

    fn name(&self) -> &'static str {
        "narrowed-start"
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Option<(StatementId, StatementId)> {
        let r = Identifier::bare("r");
        for id in commit.ids() {
            if matches!(commit.statement(id), Statement::Rule(rule) if rule.head[0].predicate == r)
            {
                let narrowed = Rule::parse(self.narrowed).expect("the rule parses");
                let narrowed = commit.replace(id, Statement::Rule(narrowed));
                return Some((narrowed, id));
            }
        }

        None
    }

    /// A fact of the narrowed rule is a fact of the written rule,
    /// with `?x` bound to the first column of its premise.
    fn recover_proof(
        &self,
        record: &Option<(StatementId, StatementId)>,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        let Some((narrowed, written)) = *record else {
            return proof.clone();
        };

        context.recover_node_by_node(proof, |id, recovered| {
            let original = recovered.original();
            let node = original.node(id);
            let Justification::Derived(instance) = &node.justification else {
                return None;
            };
            if instance.statement != narrowed {
                return None;
            }

            let mut assignment = instance.assignment_by_variable();
            let premise = original.node(instance.premises[0]);
            assignment.insert(Variable::universal("x"), premise.cells[0].clone());
            let premises = vec![recovered.image(instance.premises[0])];
            Some(ProofNode {
                predicate: node.predicate.clone(),
                cells: node.cells.clone(),
                justification: Justification::Derived(context.statement_instance(
                    written,
                    &assignment,
                    premises,
                    Some(instance),
                )),
            })
        })
    }
}

/// A shape over a rule that a transformation split has the facts of the written rule,
/// whatever its depth.
#[test]
fn a_shape_over_a_split_rule_has_the_facts_of_the_written_rule() {
    let chain: String = (0..50)
        .map(|n| format!("next({n}, {}) . mark({}) . ", n + 1, n + 1))
        .collect();
    let mut engine = Engine::new();
    push_transformation(&mut engine, SplitBodies);
    engine
        .set_program(parse(&format!(
            "{chain} conn(0) . conn(?y) :- conn(?x), next(?x, ?y), mark(?y) ."
        )))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    for depth in [1, 2, 5, 40] {
        let mut shape = QueryNode::default();
        for _ in 0..depth {
            shape = QueryNode {
                table_entries: None,
                child_information: Some(QueryChildren {
                    rule: 101,
                    head_index: 0,
                    children: vec![shape],
                }),
            };
        }
        let response = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: "conn".into(),
                table_entries: Some(EntriesQuery {
                    queries: vec![EntryQuery::Terms("50".into())],
                    pagination: None,
                }),
                child_information: shape.child_information,
            })
            .expect("the query answers");
        let facts = |address: &[usize]| -> Vec<String> {
            let node = response
                .iter()
                .find(|node| node.address_in_tree == address)
                .expect("the node is answered");
            let entries = node.table_entries.entries.iter();
            entries.map(|entry| entry.term_tuple.join(", ")).collect()
        };
        assert_eq!(facts(&[]), ["50"], "depth {depth}");
        assert_eq!(
            facts(&vec![0; depth]),
            [(50 - depth).to_string()],
            "depth {depth}"
        );
    }
}

/// A node query shows what the run derived.
/// Of a predicate that a transformation narrowed and did not keep whole, these are not all
/// facts that the written program derives, and the node has no others.
#[test]
fn a_query_shows_the_derived_part_of_a_narrowed_predicate() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, NARROWED_TO_PAIRS_FROM_A);
    engine
        .set_program(parse(
            "e(a, b) . e(c, d) .\n\
             r(?x, ?y) :- e(?x, ?y) .\n\
             out(?y) :- r(a, ?y) .\n\
             @output out .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "out"), ["b"]);

    // The trace of the protected fact names the written rules.
    let fact = Fact::parse("out(b) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    let premise = proof.premises().next().expect("one premise");
    assert_eq!(
        premise.rule().expect("a derived fact").text,
        "r(?x, ?y) :- e(?x, ?y) ."
    );

    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "r".into(),
            table_entries: None,
            child_information: None,
        })
        .expect("the query answers");
    let facts: Vec<(String, bool)> = response[0]
        .table_entries
        .entries
        .iter()
        .map(|entry| (entry.term_tuple.join(", "), entry.entry_id.is_some()))
        .collect();
    assert_eq!(facts, [("a, b".to_owned(), true)]);
    assert!(!response[0].table_entries.pagination.more_entries_exist);

    // The same holds for the facts that a rule derived, and for a selection.
    let expanded = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "r".into(),
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 2,
                head_index: 0,
                children: Vec::new(),
            }),
        })
        .expect("the query answers");
    assert_eq!(expanded[0].table_entries.entries.len(), 1);
    assert!(!expanded[0].table_entries.pagination.more_entries_exist);

    let selected = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "r".into(),
            table_entries: Some(EntriesQuery {
                queries: vec![EntryQuery::Terms("c, d".into())],
                pagination: None,
            }),
            child_information: None,
        })
        .expect("the query answers");
    assert!(selected[0].table_entries.entries.is_empty());
    assert!(!selected[0].table_entries.pagination.more_entries_exist);
}

/// A fact of an aggregate has every match of its group,
/// also if the engine stores only a part of the facts of its predicate.
#[test]
fn an_aggregate_of_a_narrowed_predicate_shows_its_matches() {
    let mut engine = Engine::new();
    let counts_from_a = NarrowedStart {
        narrowed: "r(a, #count(?y)) :- e(a, ?y) .",
    };
    push_transformation(&mut engine, counts_from_a);
    engine
        .set_program(parse(
            "e(a, b) . e(a, c) . e(d, e) .\n\
             r(?x, #count(?y)) :- e(?x, ?y) .\n\
             out(?n) :- r(a, ?n) .\n\
             @output out .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let response = engine
        .tree_for_table(TreeForTableQuery {
            predicate: "out".into(),
            table_entries: None,
        })
        .expect("the query answers");
    let counted = &response
        .child_information
        .expect("a rule derived `out`")
        .children[0];
    let matches = &counted
        .child_information
        .as_ref()
        .expect("a rule derived `r`")
        .children[0];
    let facts: Vec<String> = matches
        .table_entries
        .entries
        .iter()
        .map(|entry| entry.term_tuple.join(", "))
        .collect();
    assert_eq!(facts, ["a, b", "a, c"]);
}

/// The facts of a predicate that a transformation narrowed and did not keep whole cannot be read,
/// since the engine has only a part of what the written program derives for it.
/// A protected predicate is read as before.
#[test]
fn the_facts_of_a_narrowed_predicate_are_not_read() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, NARROWED_TO_PAIRS_FROM_A);
    engine
        .set_program(parse(
            "e(a, b) . e(c, d) .\n\
             r(?x, ?y) :- e(?x, ?y) .\n\
             out(?y) :- r(a, ?y) .\n\
             @output out .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "out"), ["b"]);

    // The engine stores `r(a, b)` alone, and the written program derives `r(c, d)` too.
    let refused = engine.row_count("r").expect_err("a part of `r` is missing");
    assert_eq!(refused.code(), codes::NOT_KEPT_IN_FULL, "{refused:?}");
    let refused = engine.cursor("r").expect_err("a part of `r` is missing");
    assert_eq!(refused.code(), codes::NOT_KEPT_IN_FULL, "{refused:?}");
    assert!(engine.argument_types("r").is_none());

    // A fact of `r` that the engine does not store is not said to be underivable.
    let fact = Fact::parse("r(c, d) .").expect("the fact parses");
    let refused = engine.trace(&[fact]).expect_err("a part of `r` is missing");
    assert_eq!(refused.code(), codes::NOT_KEPT_IN_FULL, "{refused:?}");
}

/// A transformation defining a predicate by a rule that translation refuses:
/// its head variable `?y` occurs in no body literal.
struct UnsafeDefinition;

impl Transformation for UnsafeDefinition {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        "unsafe-definition"
    }

    fn apply(&self, commit: &mut Commit<'_>) {
        let Some(source) = commit
            .ids()
            .into_iter()
            .find(|&id| matches!(commit.statement(id), Statement::Rule(_)))
        else {
            return;
        };
        let Statement::Rule(rule) = parse("helper(?x, ?y) :- keep(?x) .").statements.remove(0)
        else {
            panic!("the text is a rule");
        };

        commit.add(Statement::Rule(rule), source);
    }

    fn recover_proof(&self, _: &(), _: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        unreachable!("setting the program panics before anything is traced")
    }
}

#[test]
#[should_panic(
    expected = "the transformations `unsafe-definition` wrote a program that translation refuses"
)]
fn a_transformation_writing_what_translation_refuses_panics() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, UnsafeDefinition);
    let _ = engine.set_program(parse("keep(1) .\nout(?x) :- keep(?x) ."));
}

/// A transformation that removes the rules of `r`, and says nothing about keeping predicates whole.
struct RemoveR;

impl Transformation for RemoveR {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        "remove-r"
    }

    fn apply(&self, commit: &mut Commit<'_>) {
        let r = Identifier::bare("r");
        for id in commit.ids() {
            if matches!(commit.statement(id), Statement::Rule(rule) if rule.head[0].predicate == r)
            {
                commit.remove(id);
            }
        }
    }

    fn recover_proof(&self, _: &(), proof: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        proof.clone()
    }
}

/// The facts of a predicate whose rules a transformation removed cannot be read,
/// since a transformation that only removes statements is asked what it keeps whole too.
#[test]
fn a_transformation_that_only_removes_is_asked_what_it_keeps_whole() {
    let mut engine = Engine::new();
    push_transformation(&mut engine, RemoveR);
    engine
        .set_program(parse(
            "r(a) . s(b) . r(?x) :- s(?x) . q(?x) :- s(?x) . @output q .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let refused = engine.rows("r").expect_err("a part of `r` is missing");
    assert_eq!(refused.code(), codes::NOT_KEPT_IN_FULL, "{refused:?}");
}

/// Transformations set after the program take effect for it at once,
/// as transformations set before do.
#[test]
fn transformations_set_after_the_program_take_effect_at_once() {
    let source = "s(1) . s(2) . r(?x) :- s(?x) . q(?x) :- r(?x) . @output q .";
    let mut before = Engine::new();
    push_transformation(&mut before, RemoveR);
    before
        .set_program(parse(source))
        .expect("the program is set");
    before.reason().expect("reasoning reaches the fixpoint");
    assert!(
        rows(&mut before, "q").is_empty(),
        "the transformation removes the rule of `r`"
    );

    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);

    push_transformation(&mut engine, RemoveR);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), rows(&mut before, "q"));
}
