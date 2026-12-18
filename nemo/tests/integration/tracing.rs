//! Tracing: derivations of facts, found by grounded backward search.
//!
//! The oracle is a proof checker over the written program:
//! every node's fact must hold in the store,
//! every derivation must be an instance of its written rule
//! (the head and each premise its literal under the assignment),
//! and every premise must come before the node it supports.
//! A response that passes is a valid proof.

mod query;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use nemo::{
    codes,
    engine::Engine,
    model::{Atom, Fact, Literal, Program, Rule, TermKind, VariableKind},
    trace::{Proof, TraceResponse, VERSION},
};
use nemo_physical::value::DataValue;

use crate::common::{TempDirectory, extend, parse, parse_into, run};

/// Traces one fact given in fact syntax.
fn trace(engine: &mut Engine, fact: &str) -> TraceResponse {
    let fact = Fact::parse(fact).expect("the fact parses");
    engine.trace(&[fact]).expect("tracing answers")
}

/// The rows of a predicate rendered canonically, for the checker.
fn stored(engine: &mut Engine, predicate: &str) -> Vec<Vec<String>> {
    engine
        .rows(predicate)
        .expect("the predicate exists")
        .into_iter()
        .map(|row| row.iter().map(ToString::to_string).collect())
        .collect()
}

/// Splits a fact in term syntax into its predicate and its terms.
fn split_fact(fact: &str) -> (String, Vec<String>) {
    let open = if fact.starts_with('<') {
        fact.find('>').expect("a closed predicate") + 1
    } else {
        fact.find('(').expect("an argument list")
    };
    let predicate = fact[..open]
        .trim_start_matches('<')
        .trim_end_matches('>')
        .to_owned();
    let inner = &fact[open + 1..fact.len() - 1];
    let mut terms = Vec::new();
    let (mut depth, mut quoted, mut escaped, mut start) = (0, false, false, 0);
    for (position, character) in inner.char_indices() {
        match character {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '(' | '[' | '{' | '<' if !quoted => depth += 1,
            ')' | ']' | '}' | '>' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                terms.push(inner[start..position].trim().to_owned());
                start = position + 1;
            }
            _ => {}
        }
    }

    if !inner.trim().is_empty() {
        terms.push(inner[start..].trim().to_owned());
    }

    (predicate, terms)
}

/// Checks a response, validating every node against the engine and the written program:
/// facts hold, derivations are instances of their written rules,
/// and premises come before the nodes they support.
fn check(engine: &mut Engine, response: &TraceResponse) {
    for traced in &response.facts {
        if let Some(node) = traced.node {
            assert_eq!(
                response.nodes[node].fact, traced.fact,
                "a fact's node is the fact"
            );
        }
    }

    for id in 0..response.nodes.len() {
        check_node(engine, response.node_proof(id));
    }
}

/// Checks one node of a response, as [check] describes.
fn check_node(engine: &mut Engine, proof: Proof<'_>) {
    let (predicate, terms) = split_fact(proof.fact());
    let rows = stored(engine, &predicate);
    assert!(
        rows.contains(&terms),
        "{} is claimed but not stored",
        proof.fact()
    );
    let (Some(rule), Some(derivation)) = (proof.rule(), proof.derivation()) else {
        return;
    };

    assert!(
        derivation.step >= 1,
        "derivations happen at reasoning steps"
    );
    let parsed = Rule::parse(&rule.text).expect("rule texts re-parse");
    let values: HashMap<String, String> = derivation
        .assignment
        .iter()
        .map(|binding| (binding.variable.clone(), binding.value.clone()))
        .collect();
    assert!(
        parsed
            .head
            .iter()
            .any(|atom| instance_of(atom, proof.fact(), &values)),
        "{} is not an instance of a head of {}",
        proof.fact(),
        rule.text
    );
    let mut positives = Vec::new();
    let mut negatives = Vec::new();
    for literal in &parsed.body {
        match literal {
            Literal::Positive(atom) => positives.push(atom),
            Literal::Negative(atom) => negatives.push(atom),
            Literal::Operation(_) => {}
        }
    }

    let premises: Vec<Proof<'_>> = proof.premises().collect();
    if derivation.aggregate.is_some() {
        assert!(
            premises.is_empty() || premises.len() == positives.len(),
            "an aggregate node carries either a witness or a summary"
        );
    } else {
        assert_eq!(
            premises.len(),
            positives.len(),
            "one premise per positive body atom of {}",
            rule.text
        );
    }

    for (premise, atom) in premises.iter().zip(&positives) {
        assert!(
            premise.id() < proof.id(),
            "the premise {} comes before {}",
            premise.fact(),
            proof.fact()
        );
        assert!(
            instance_of(atom, premise.fact(), &values),
            "{} is not an instance of `{atom}` in {}",
            premise.fact(),
            rule.text
        );
    }

    assert_eq!(derivation.absences.len(), negatives.len());
    for (absence, atom) in derivation.absences.iter().zip(&negatives) {
        assert!(
            instance_of(atom, absence, &values),
            "{absence} is not an instance of `~{atom}` in {}",
            rule.text
        );
    }
}

/// Whether a fact is an instance of a written atom under an
/// assignment: same predicate, and every variable the assignment binds
/// takes its value. Named arguments and constants are left to the
/// engine.
fn instance_of(atom: &Atom, fact: &str, values: &HashMap<String, String>) -> bool {
    let (predicate, terms) = split_fact(fact);
    let written = atom.predicate.to_string();
    if written.trim_start_matches('<').trim_end_matches('>') != predicate {
        return false;
    }
    if atom.labels.is_some() {
        return true;
    }

    atom.terms.len() == terms.len()
        && atom.terms.iter().zip(&terms).all(|(term, value)| {
            let TermKind::Variable(variable) = &term.kind else {
                return true;
            };
            if variable.kind != VariableKind::Universal {
                return true;
            }

            values
                .get(&variable.to_string())
                .is_none_or(|bound| bound == value)
        })
}

#[test]
fn a_chain_derivation_traces_to_its_loaded_leaves() {
    let mut engine = run("
        edge(a, b) . edge(b, c) . edge(c, d) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ");
    let response = trace(&mut engine, "reach(a, d) .");
    assert!(response.proof(0).is_some());
    check(&mut engine, &response);

    // The chain bottoms out in the loaded edges, which no rule derives.
    let leaves: Vec<&str> = response
        .nodes
        .iter()
        .filter(|node| node.derivation.is_none())
        .map(|node| node.fact.as_str())
        .collect();
    assert_eq!(leaves, ["edge(a, b)", "edge(b, c)", "edge(c, d)"]);

    // The ASCII rendering shows instantiated rules.
    let ascii = response.ascii();
    assert!(ascii.contains("reach(a, d) :-"), "{ascii}");
    assert!(ascii.contains("└─"), "{ascii}");
}

#[test]
fn derivations_are_traced_at_the_instant_of_their_run() {
    let mut engine = run("
        item(a) .
        stamped(?x, ?t) :- item(?x), ?t = NOW() .
        current(?x) :- stamped(?x, ?t), ?t = NOW() .
    ");

    // The clock moves on between reasoning and tracing.
    std::thread::sleep(Duration::from_millis(5));
    let response = trace(&mut engine, "current(a) .");
    assert!(response.proof(0).is_some());
    check(&mut engine, &response);
}

#[test]
fn a_tree_has_one_statement_per_line_from_the_first_column() {
    let mut engine = run("
        edge(a, b) . edge(b, c) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
        both(?x, ?z) :- reach(?x, ?y), reach(?x, ?z), edge(?y, ?z) .
    ");
    let facts = ["both(a, c) .", "edge(a, b) .", "reach(c, a) ."]
        .map(|fact| Fact::parse(fact).expect("the fact parses"));
    let response = engine.trace(&facts).expect("tracing answers");

    // A derived fact is the instance of its rule, and a loaded one a fact statement.
    // A derived fact that is shown already, and a fact that does not hold, are notes.
    assert_eq!(
        response.ascii(),
        "both(a, c) :- reach(a, b), reach(a, c), edge(b, c) .\n\
         ├─ reach(a, b) :- edge(a, b) .\n\
         │  └─ edge(a, b) .\n\
         ├─ reach(a, c) :- reach(a, b), edge(b, c) .\n\
         │  ├─ reach(a, b) (shown above)\n\
         │  └─ edge(b, c) .\n\
         └─ edge(b, c) .\n\
         \n\
         edge(a, b) .\n\
         \n\
         reach(c, a) does not hold\n"
    );
}

#[test]
fn an_underivable_fact_reports_not_derived() {
    let mut engine = run("
        edge(a, b) .
        reach(?x, ?y) :- edge(?x, ?y) .
    ");
    let response = trace(&mut engine, "reach(b, a) .");
    assert_eq!(response.facts[0].node, None);
    assert!(response.nodes.is_empty());
    assert_eq!(response.ascii(), "reach(b, a) does not hold\n");
}

#[test]
fn a_loaded_fact_traces_to_a_leaf() {
    let mut engine = run("edge(a, b) . reach(?x, ?y) :- edge(?x, ?y) .");
    let response = trace(&mut engine, "edge(a, b) .");
    let proof = response.proof(0).expect("the fact holds");
    assert!(proof.derivation().is_none());
    assert!(response.rules.is_empty());
}

/// Under a base, a bare name is relative to the base,
/// so a trace writes the predicate `edge` in angle brackets, apart from the bare `edge`.
#[test]
fn predicates_under_a_base_are_written_as_the_program_reads_them() {
    let mut engine = run("
        @base <http://example.org/> .
        <edge>(1) .
        edge(2) .
        r(?x) :- <edge>(?x) .
    ");
    let response = trace(&mut engine, "<http://example.org/r>(1) .");
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["<edge>(1)"]);

    let facts = response.nodes.iter().map(|node| node.fact.as_str());
    let traced = response.facts.iter().map(|traced| traced.fact.as_str());
    assert!(
        facts.chain(traced).all(|fact| fact != "edge(1)"),
        "{response:?}"
    );
}

/// A trace writes a predicate whose name would be parsed as something else before a `(`
/// in angle brackets, as the program has to write it.
#[test]
fn predicates_named_like_builtins_are_traced_in_brackets() {
    let mut engine = run("<STRLEN>(1) . r(?x) :- <STRLEN>(?x) .");
    let response = trace(&mut engine, "r(1) .");
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["<STRLEN>(1)"]);
}

/// A traced fact names a null by the number that the engine writes for it,
/// or by the label of a blank node of the program.
#[test]
fn a_null_is_traced_by_its_number_or_its_label() {
    // The null of an existential rule has no label.
    let mut engine = run("person(alice) . parent(?x, !y) :- person(?x) .");
    let response = trace(&mut engine, "parent(alice, _:0) .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(proof.fact(), "parent(alice, _:0)");

    // The null of a blank node has the label and a number.
    let mut engine = run("p(_:a) . q(?x) :- p(?x) .");
    for fact in ["q(_:0) .", "q(_:a) ."] {
        let response = trace(&mut engine, fact);
        let proof = response.proof(0).expect("the fact holds");
        assert_eq!(proof.fact(), "q(_:0)", "{fact}");
    }

    // A number goes before a label: the blank node `_:0` here is the second null.
    let mut engine = run("p(_:b, first) . p(_:0, second) .");
    let response = trace(&mut engine, "p(_:0, first) .");
    assert!(response.proof(0).is_some(), "{response:?}");
    let response = trace(&mut engine, "p(_:0, second) .");
    assert!(response.proof(0).is_none(), "{response:?}");

    // No null has the number 2, and no blank node that label.
    let fact = Fact::parse("p(_:2, first) .").expect("a fact");
    let problem = engine.trace(&[fact]).expect_err("no such null");
    assert_eq!(problem.code(), codes::UNKNOWN_BLANK_NODE, "{problem:?}");
}

#[test]
fn assignments_name_the_source_variables() {
    let mut engine = run("
        edge(a, b) . edge(b, c) .
        reach(?x, ?z) :- edge(?x, ?y), edge(?y, ?z) .
    ");
    let response = trace(&mut engine, "reach(a, c) .");
    let derivation = response
        .proof(0)
        .and_then(|proof| proof.derivation())
        .expect("a derived fact");
    let mut bindings: Vec<(String, String)> = derivation
        .assignment
        .iter()
        .map(|binding| (binding.variable.clone(), binding.value.clone()))
        .collect();
    bindings.sort();
    assert_eq!(
        bindings,
        vec![
            ("?x".to_owned(), "a".to_owned()),
            ("?y".to_owned(), "b".to_owned()),
            ("?z".to_owned(), "c".to_owned()),
        ]
    );
}

#[test]
fn negation_shows_as_absence_patterns() {
    let mut engine = run("
        node(a) . node(b) . node(c) . edge(a, b) .
        isolated(?x) :- node(?x), ~edge(?x, ?y), ~edge(?z, ?x) .
    ");
    let response = trace(&mut engine, "isolated(c) .");
    check(&mut engine, &response);
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(proof.premises().count(), 1, "one positive premise: node(c)");
    let absences = &proof.derivation().expect("a derived fact").absences;
    assert_eq!(
        absences,
        &["edge(c, ?y)", "edge(?z, c)"],
        "shared columns ground, private ones stay as written"
    );
}

#[test]
fn aggregates_summarize_their_group() {
    let mut engine = run("
        data(g, 1) . data(g, 2) . data(g, 3) . data(h, 5) .
        total(?g, #count(?v)) :- data(?g, ?v) .
    ");
    let response = trace(&mut engine, "total(g, 3) .");
    check(&mut engine, &response);
    let derivation = response
        .proof(0)
        .and_then(|proof| proof.derivation())
        .expect("a derived fact");
    assert_eq!(
        derivation
            .aggregate
            .expect("an aggregate node carries its summary")
            .matches,
        3,
        "the group's three rows are summarized, not inlined"
    );
}

#[test]
fn a_min_result_carries_its_witness() {
    let mut engine = run("
        price(book, 7) . price(book, 3) . price(book, 9) .
        cheapest(?item, #min(?p)) :- price(?item, ?p) .
    ");
    let response = trace(&mut engine, "cheapest(book, 3) .");
    check(&mut engine, &response);
    let proof = response.proof(0).expect("the fact holds");
    let summary = proof
        .derivation()
        .and_then(|derivation| derivation.aggregate);
    assert_eq!(summary.expect("summary").matches, 3);
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(
        premises,
        ["price(book, 3)"],
        "the minimum's witness row is inlined"
    );
}

#[test]
fn existential_derivations_trace_through_their_nulls() {
    let mut engine = run("
        person(alice) .
        parent(?x, !y) :- person(?x) .
        parented(?x) :- parent(?x, ?y) .
    ");
    let response = trace(&mut engine, "parented(alice) .");
    check(&mut engine, &response);

    // The premise is the created fact, whose null renders in data
    // syntax; its own proof grounds the frontier back to the person.
    let proof = response.proof(0).expect("the fact holds");
    let created = proof.premises().next().expect("a premise");
    assert!(
        split_fact(created.fact()).1[1].starts_with("_:"),
        "the null renders as data syntax: {}",
        created.fact()
    );
    assert!(
        created.rule().is_some(),
        "the created fact is itself derived"
    );
    let premises: Vec<&str> = created.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["person(alice)"]);
}

#[test]
fn added_rows_trace_to_their_leaves_and_dirty_engines_refuse() {
    let mut engine = run("
        @input edge .
        edge(a, b) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ");
    engine
        .add_rows("edge", [vec![DataValue::iri("b"), DataValue::iri("c")]])
        .expect("post-fixpoint rows land");

    // Pending updates refuse tracing: traces describe the reasoned
    // store, never a mid-state one.
    let fact = Fact::parse("reach(a, b) .").expect("the fact parses");
    assert!(!engine.is_at_fixpoint());
    let refusal = engine.trace(&[fact]).expect_err("a dirty engine refuses");
    assert_eq!(refusal.code(), codes::PENDING_UPDATES);

    engine.reason().expect("reasoning continues");
    let response = trace(&mut engine, "reach(a, c) .");
    check(&mut engine, &response);
    assert!(
        response
            .nodes
            .iter()
            .any(|node| node.fact == "edge(b, c)" && node.derivation.is_none()),
        "the edge added through `add_rows` appears as a leaf"
    );
}

#[test]
fn rule_names_reach_the_protocol() {
    let mut engine = run("
        edge(a, b) .
        #[name(\"base case\")]
        reach(?x, ?y) :- edge(?x, ?y) .
    ");
    let response = trace(&mut engine, "reach(a, b) .");
    let rule = response
        .proof(0)
        .and_then(|proof| proof.rule())
        .expect("a derived fact");
    assert_eq!(rule.name.as_deref(), Some("base case"));
    assert!(rule.source.is_some(), "the rule has a source position");
}

#[test]
fn module_rules_attribute_back_to_their_use() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    std::fs::write(
        directory.join("closure.rls"),
        "
        @input edge(from: any, to: any) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
        @output reach .
        ",
    )
    .expect("the module writes");
    let mut engine = Engine::new();
    let source = "
        edge(a, b) .
        @use closure { edge: edge } as closure .
        path(?x, ?y) :- closure::reach(?x, ?y) .
        ";

    // A `@use` resolves against the directory of the file it stands in.
    let file = engine
        .register_source(directory.join("main.rls").display().to_string(), source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let response = trace(&mut engine, "path(a, b) .");
    check(&mut engine, &response);

    // The instantiated module rule carries provenance back to the
    // statements it derives from.
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof
        .premises()
        .next()
        .and_then(|premise| premise.rule())
        .expect("the module rule derived the reach fact");

    // It stands in the module file, instantiated by the program's `@use`.
    assert_eq!(rule.instances.len(), 1, "{:?}", rule.instances);
    assert!(
        rule.instances[0].text.starts_with("@use closure"),
        "{:?}",
        rule.instances
    );
    assert!(
        rule.source
            .as_ref()
            .is_some_and(|source| source.file.ends_with("closure.rls")),
        "{:?}",
        rule.source
    );
}

#[test]
fn a_shared_premise_is_one_node() {
    let mut engine = run("
        p(a) .
        q(?x) :- p(?x) .
        r(?x) :- q(?x), p(?x) .
    ");
    let response = trace(&mut engine, "r(a) .");
    check(&mut engine, &response);
    let facts: Vec<&str> = response
        .nodes
        .iter()
        .map(|node| node.fact.as_str())
        .collect();
    assert_eq!(
        facts,
        ["p(a)", "q(a)", "r(a)"],
        "premises come first, each fact once"
    );
    assert_eq!(response.facts[0].node, Some(2));
    assert_eq!(response.rules.len(), 2, "each rule is listed once");
}

#[test]
fn a_fact_several_derivations_use_is_one_node() {
    let mut engine = run("
        e(1) .
        p(?x) :- e(?x) .
        q(?x) :- p(?x) .
        r(?x) :- p(?x) .
        s(?x) :- q(?x), r(?x) .
    ");
    let response = trace(&mut engine, "s(1) .");
    check(&mut engine, &response);
    let proof = response.proof(0).expect("s(1) is derived");
    let [q, r]: [Proof<'_>; 2] = proof
        .premises()
        .collect::<Vec<_>>()
        .try_into()
        .expect("two premises");
    let p_under_q = q.premises().next().expect("p(1) under q(1)");
    let p_under_r = r.premises().next().expect("p(1) under r(1)");
    assert_eq!(p_under_q.id(), p_under_r.id(), "p(1) is one node");
    assert!(response.ascii().contains("p(1) (shown above)"));
    let inferences: Vec<String> = (0..response.nodes.len())
        .map(|id| response.node_proof(id))
        .filter(|proof| proof.rule().is_some())
        .map(|proof| proof.to_string())
        .collect();
    assert_eq!(
        inferences,
        [
            "p(1) :- e(1) .",
            "q(1) :- p(1) .",
            "r(1) :- p(1) .",
            "s(1) :- q(1), r(1) ."
        ]
    );
}

#[test]
fn a_proof_sharing_its_premises_stays_as_large_as_its_facts() {
    // Each `d` stands on the one before it twice, once through `f`:
    // unfolded, the proof of d(20) would hold a million nodes.
    let mut engine = run("
        d(0) .
        f(?i) :- d(?i) .
        d(?i + 1) :- d(?i), f(?i), ?i < 20 .
    ");
    let response = trace(&mut engine, "d(20) .");
    assert!(response.proof(0).is_some(), "d(20) is derived");
    check(&mut engine, &response);
    let size = serde_json::to_string(&response)
        .expect("the response serializes")
        .len();
    assert!(size < 100_000, "the response takes {size} bytes");
}

#[test]
fn recursion_over_a_cyclic_graph_traces_in_polynomial_time() {
    // A random graph of many cycles, whose reachability facts share their blocks with their
    // premises. Each fact is proven from facts added before it, so the cycles cost nothing.
    let mut engine = run("
        edge(n0, n12) . edge(n0, n39) . edge(n1, n34) . edge(n2, n0) . edge(n2, n37) .
        edge(n3, n11) . edge(n5, n27) . edge(n5, n32) . edge(n5, n38) . edge(n6, n12) .
        edge(n7, n16) . edge(n7, n23) . edge(n7, n38) . edge(n8, n31) . edge(n8, n38) .
        edge(n9, n24) . edge(n9, n37) . edge(n10, n1) . edge(n11, n1) . edge(n12, n9) .
        edge(n12, n16) . edge(n12, n17) . edge(n12, n23) . edge(n12, n24) . edge(n12, n26) .
        edge(n13, n33) . edge(n16, n26) . edge(n16, n28) . edge(n16, n39) . edge(n17, n19) .
        edge(n17, n31) . edge(n17, n39) . edge(n18, n6) . edge(n18, n35) . edge(n19, n22) .
        edge(n19, n23) . edge(n20, n1) . edge(n20, n25) . edge(n21, n5) . edge(n21, n33) .
        edge(n21, n35) . edge(n23, n10) . edge(n23, n15) . edge(n23, n26) . edge(n23, n31) .
        edge(n24, n4) . edge(n24, n18) . edge(n24, n33) . edge(n25, n6) . edge(n26, n5) .
        edge(n26, n39) . edge(n27, n38) . edge(n28, n3) . edge(n28, n15) . edge(n28, n31) .
        edge(n29, n20) . edge(n30, n14) . edge(n30, n19) . edge(n30, n23) . edge(n30, n31) .
        edge(n31, n10) . edge(n31, n12) . edge(n31, n16) . edge(n31, n17) . edge(n31, n19) .
        edge(n32, n1) . edge(n32, n28) . edge(n32, n36) . edge(n33, n12) . edge(n33, n27) .
        edge(n36, n5) . edge(n36, n35) . edge(n37, n3) . edge(n37, n7) . edge(n37, n23) .
        edge(n38, n17) . edge(n38, n27) . edge(n38, n30) . edge(n39, n24) . edge(n39, n36) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ");
    let response = trace(&mut engine, "reach(n29, n14) .");
    assert!(response.proof(0).is_some(), "reach(n29, n14) is derived");
    check(&mut engine, &response);
}

#[test]
fn a_body_of_free_variables_is_traced_by_its_first_match() {
    // No variable of the body occurs in the head, so the fact grounds none of them,
    // and every combination of five `d` facts matches the body: 24⁵, about eight million.
    let facts: String = (0..24).map(|value| format!("d({value}) . ")).collect();
    let mut engine = run(&format!(
        "{facts} g(z) :- d(?a), d(?b), d(?c), d(?d), d(?e) ."
    ));

    let started = Instant::now();
    let response = trace(&mut engine, "g(z) .");

    // Reading one match takes milliseconds, and reading them all many seconds.
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the trace took {:?}",
        started.elapsed()
    );

    check(&mut engine, &response);
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["d(0)"; 5]);
}

#[test]
fn matches_with_a_fact_newer_than_the_traced_one_are_passed_over_together() {
    // The `d` facts are derived from 40 downwards, each after the `g` fact of the one before.
    // So g(20) is derived while `d` has only the values from 20 on,
    // and a match with a smaller value is no witness of it.
    // The first of the body's atoms with such a value rules out every match that has it:
    // a few dozen checks, where the matches that start with a smaller value are millions.
    let mut engine = run("
        d(40) .
        d(?x - 1) :- d(?x), g(?x), ?x > 0 .
        g(?x) :- d(?x), d(?a), d(?b), d(?c), d(?e) .
    ");

    let started = Instant::now();
    let response = trace(&mut engine, "g(20) .");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the trace took {:?}",
        started.elapsed()
    );

    check(&mut engine, &response);
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["d(20)"; 5]);
}

#[test]
fn responses_serialize_to_one_json_format() {
    let mut engine = run("edge(a, b) . reach(?x, ?y) :- edge(?x, ?y) .");
    let response = trace(&mut engine, "reach(a, b) .");
    let json = serde_json::to_string(&response).expect("the response serializes");
    assert!(
        json.starts_with(r#"{"version":1,"facts":[{"fact":"reach(a, b)","node":1}],"nodes":["#),
        "{json}"
    );
    let back: TraceResponse = serde_json::from_str(&json).expect("the response round-trips");
    assert_eq!(back, response);
}

/// A trace names facts by their written columns.
/// An engine that retains its imports stores them that way,
/// and the leaf of an imported fact is the fact as written.
/// It still leaves out the rows that no rule can use.
#[test]
fn imported_facts_trace_at_their_written_width_when_retained() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_tracing_retained.csv");
    std::fs::write(&path, "a,label,7\nb,other,2\n").expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_tracing_retained.csv\", format: (string,string,int)} .
big(?x) :- p(?x, ?label, ?n), ?n > 5 .
";
    let mut engine = Engine::new();
    engine
        .keep_import_columns()
        .expect("the engine has no program");
    let program = parse_into(&mut engine, source);
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let response = trace(&mut engine, "big(\"a\") .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(
        proof.premises().next().map(|premise| premise.fact()),
        Some("p(\"a\", \"label\", 7)"),
        "the leaf is the imported fact as written"
    );
    assert_eq!(
        engine
            .row_count("p")
            .map_err(|refusal| refusal.message().to_owned()),
        Err(String::from(
            "`p` is not kept in full: only the facts that the rules can use are kept"
        ))
    );
}

/// Without retained import columns, a column no rule reads is never stored:
/// the leaf shows the written variable at its position.
#[test]
fn unread_import_columns_trace_as_written() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_tracing_pruned.csv");
    std::fs::write(
        &path,
        "a,label,7
b,other,2
",
    )
    .expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_tracing_pruned.csv\", format: (string,string,int)} .
big(?x) :- p(?x, ?label, ?n), ?n > 5 .
@output big .
";
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, source);
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let response = trace(&mut engine, "big(\"a\") .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(
        proof.premises().next().map(|premise| premise.fact()),
        Some("p(\"a\", ?label, 7)")
    );
    assert!(
        proof
            .derivation()
            .expect("a derived fact")
            .assignment
            .iter()
            .all(|binding| binding.variable != "?label"),
        "the run never had the label"
    );
}

/// A negated atom over an import with an unread column is traced as written too.
#[test]
fn a_negated_atom_over_an_unread_import_column_traces_as_written() {
    let mut engine = Engine::new();
    engine
        .register_resource("pairs.csv", b"1,a\n2,b\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@declare pair(any, any) .
             @import pair from csv { resource: \"pairs.csv\" } .
             candidate(1) . candidate(3) .
             unpaired(?x) :- candidate(?x), ~pair(?x, _) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let response = trace(&mut engine, "unpaired(3) .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(
        proof.derivation().expect("a derived fact").absences,
        ["pair(3, _)"]
    );
}

/// Tracing every stored row of predicates hands out one response in parts:
/// together they check, every row and named fact is one node,
/// and a fact several rows use is proven and listed once.
#[test]
fn stored_rows_trace_into_one_response_in_parts() {
    let mut engine = run("
        edge(a, b) . edge(b, c) . edge(c, d) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
        far(?x) :- reach(?x, d) .
    ");
    let named = [
        Fact::parse("reach(a, d) .").expect("the fact parses"),
        Fact::parse("reach(d, a) .").expect("the fact parses"),
    ];
    let mut response = TraceResponse {
        version: VERSION,
        facts: Vec::new(),
        nodes: Vec::new(),
        rules: Vec::new(),
    };
    let mut parts = 0;
    response.facts = engine
        .trace_predicates(
            &[String::from("far"), String::from("reach")],
            &named,
            |part| {
                parts += 1;
                response.nodes.extend(part.nodes);
                response.rules.extend(part.rules);
                Ok(())
            },
        )
        .expect("every row traces");
    check(&mut engine, &response);
    assert_eq!(parts, 1, "twelve nodes fit into one part");

    let mut facts: Vec<&str> = response
        .nodes
        .iter()
        .map(|node| node.fact.as_str())
        .collect();
    let listed = facts.len();
    facts.sort_unstable();
    facts.dedup();
    assert_eq!(facts.len(), listed, "each fact is one node");

    // The three far facts, the six reach facts, and the three edges they stand on.
    assert_eq!(listed, 12);
    assert_eq!(response.rules.len(), 3, "each rule is listed once");
    assert!(
        response.facts[0]
            .node
            .is_some_and(|node| response.nodes[node].fact == "reach(a, d)")
    );
    assert_eq!(response.facts[1].node, None);

    let refusal = engine
        .trace_predicates(&[String::from("nowhere")], &[], |_| Ok(()))
        .expect_err("an unknown predicate is refused");
    assert_eq!(refusal.code(), codes::UNKNOWN_PREDICATE, "{refusal:?}");
    assert_eq!(refusal.field("predicate"), Some("nowhere"));
}

/// A response with more nodes than a part holds comes in several parts.
/// A node names its premises by their position in the whole response,
/// and a rule is listed in the first part that applies it.
#[test]
fn a_long_response_comes_in_several_parts() {
    let items: String = (0..1100).map(|item| format!("item({item}) . ")).collect();
    let mut engine = run(&format!("{items} kept(?x) :- item(?x) ."));
    let mut nodes = Vec::new();
    let mut sizes = Vec::new();
    let mut rules = Vec::new();
    engine
        .trace_predicates(&[String::from("kept")], &[], |part| {
            sizes.push(part.nodes.len());
            rules.push(part.rules.len());
            nodes.extend(part.nodes);
            Ok(())
        })
        .expect("every row traces");

    // Each of the 1100 rows is one node, and so is the fact it follows from.
    assert_eq!(sizes, [1024, 1024, 152]);
    assert_eq!(rules, [1, 0, 0]);
    for (id, node) in nodes.iter().enumerate() {
        let Some(derivation) = &node.derivation else {
            continue;
        };

        let [premise] = derivation.premises[..] else {
            panic!("{} has one premise", node.fact);
        };
        assert!(premise < id, "a premise comes before its node");
        assert_eq!(
            node.fact.replace("kept", "item"),
            nodes[premise].fact,
            "the premise is the fact that the rule read"
        );
    }
}

/// Before the fixpoint, the check lets a fact pass that names a null by a number that no
/// null has yet, since reasoning can still create that null.
#[test]
fn a_null_that_reasoning_can_create_passes_the_check_before_reasoning() {
    let fact = |text: &str| Fact::parse(text).expect("the fact parses");
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        "person(alice) . parent(?x, !y) :- person(?x) .",
    );
    engine.set_program(program).expect("the program loads");
    engine
        .check_traceable(&[fact("parent(alice, _:0) ."), fact("parent(alice, _:1) .")])
        .expect("reasoning can create both nulls");

    // At the fixpoint there is one null.
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
        .check_traceable(&[fact("parent(alice, _:0) .")])
        .expect("the null exists");
    let refusal = engine
        .check_traceable(&[fact("parent(alice, _:1) .")])
        .expect_err("no null has the number 1");
    assert_eq!(refusal.code(), codes::UNKNOWN_BLANK_NODE, "{refusal:?}");
}

/// A loaded program is enough to check the facts that a trace is to explain,
/// so a fact that cannot be traced is found before reasoning.
#[test]
fn facts_are_checked_against_the_program_before_reasoning() {
    let fact = |text: &str| Fact::parse(text).expect("the fact parses");
    let mut engine = Engine::new();
    let refusal = engine
        .check_traceable(&[fact("reach(a, b) .")])
        .expect_err("no program is loaded");
    assert_eq!(refusal.code(), codes::NO_PROGRAM, "{refusal:?}");

    let program = parse_into(
        &mut engine,
        "edge(a, b) . edge(_:x, b) . reach(?x, ?y) :- edge(?x, ?y) .",
    );
    engine.set_program(program).expect("the program loads");
    assert!(!engine.is_at_fixpoint());

    // A fact of a derived predicate passes, although no rule has derived it yet.
    engine
        .check_traceable(&[fact("reach(a, b) ."), fact("edge(_:x, b) .")])
        .expect("the facts fit the program");

    // The check refuses what a trace refuses.
    for (text, code) in [
        ("nowhere(a) .", codes::UNKNOWN_PREDICATE),
        ("reach(a) .", codes::FACT_ARITY),
        ("reach(_:nope, b) .", codes::UNKNOWN_BLANK_NODE),
    ] {
        let refusal = engine
            .check_traceable(&[fact("reach(a, b) ."), fact(text)])
            .expect_err("the fact does not fit the program");
        assert_eq!(refusal.code(), code, "{text}: {refusal:?}");
    }

    // The check stores nothing, and reasoning and tracing go on as without it.
    engine.reason().expect("reasoning reaches the fixpoint");
    let response = trace(&mut engine, "reach(a, b) .");
    check(&mut engine, &response);
}

/// A fact of a predicate without a number of arguments passes the check only while an unread
/// import can still give the predicate one.
/// The check refuses every other such fact, as a trace does.
#[test]
fn a_fact_of_a_predicate_without_arguments_is_checked_once_no_import_can_size_it() {
    let fact = |text: &str| Fact::parse(text).expect("the fact parses");
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", Vec::<u8>::new())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "p.csv" } . @output p, q ."#,
        ))
        .expect("the program is set");

    engine
        .check_traceable(&[fact("p(1, 2) .")])
        .expect("the import of `p` is not read yet");
    let refusal = engine
        .check_traceable(&[fact("q(1) .")])
        .expect_err("no import gives `q` rows");
    assert_eq!(refusal.code(), codes::UNKNOWN_PREDICATE, "{refusal:?}");

    // The import has no rows, so `p` has no number of arguments after the run either.
    engine.reason().expect("reasoning reaches the fixpoint");
    for text in ["p(1, 2) .", "q(1) ."] {
        let checked = engine
            .check_traceable(&[fact(text)])
            .expect_err("no import is unread");
        let traced = engine
            .trace(&[fact(text)])
            .expect_err("the predicate has no number of arguments");
        assert_eq!(
            checked.code(),
            codes::UNKNOWN_PREDICATE,
            "{text}: {checked:?}"
        );
        assert_eq!(traced.code(), checked.code(), "{text}: {traced:?}");
    }
}

/// A traced fact naming a blank node the program never created is a
/// refusal by name, not a bug report.
#[test]
fn blank_nodes_the_program_never_created_are_refused_by_name() {
    let mut engine = run("p(_:a) . q(?x) :- p(?x) .");
    let fact = Fact::parse("q(_:nope) .").expect("a fact");
    let problem = engine.trace(&[fact]).expect_err("no such blank node");
    assert_eq!(problem.code(), codes::UNKNOWN_BLANK_NODE, "{problem:?}");
}

/// An error about a traced fact has no label, since the fact is written outside the program.
/// A note quotes the term that a label would mark, with the fact around it.
#[test]
fn an_error_about_a_traced_fact_quotes_the_fact() {
    let mut engine = run("@prefix wd: <http://example.org/wd/> .
        @declare p(name: any) .
        p(wd:42) .");
    for (text, code, note) in [
        ("p(?x)", codes::NOT_GROUND, "at `?x` in the fact `p(?x)`"),
        (
            "p(nme: 1)",
            codes::UNKNOWN_ARGUMENT,
            "at `1` in the fact `p(nme: 1)`",
        ),
        (
            "p((1, 1 / 0))",
            codes::CONSTANT_EXPRESSION_ERRORS,
            "at `1 / 0` in the fact `p((1, 1 / 0))`: division by zero",
        ),
        (
            "p(ex:a)",
            codes::UNDECLARED_PREFIX,
            "at `ex:a` in the fact `p(ex:a)`",
        ),
        ("ex:p(1)", codes::UNDECLARED_PREFIX, "in the fact `ex:p(1)`"),
    ] {
        let fact = Fact::parse_loose(text).expect("the text is a fact");
        for problem in [
            engine
                .check_traceable(std::slice::from_ref(&fact))
                .expect_err("the fact does not fit the program"),
            engine
                .trace(&[fact])
                .expect_err("the fact does not fit the program"),
        ] {
            assert_eq!(problem.code(), code, "{text}: {problem:?}");
            assert!(problem.labels().is_empty(), "{text}: {problem:?}");
            assert_eq!(problem.notes(), [note], "{text}: {problem:?}");
        }
    }

    // A hint quotes the terms of the fact too.
    let fact = Fact::parse_loose("p(wd: 42)").expect("the text is a fact");
    let problem = engine
        .trace(&[fact])
        .expect_err("the argument has no such name");
    assert_eq!(
        problem.hints(),
        ["write `wd:42` without spaces for the prefixed name"],
        "{problem:?}"
    );
}

/// A traced fact names a predicate of a module by its path, and a trace writes the predicate
/// so, in its facts and in the texts of its rules.
/// An error about such a fact quotes the path as it was given.
#[test]
fn a_predicate_of_a_module_is_traced_by_its_path() {
    let mut engine = run("@module tc {
            @input edge .
            @output reach .
            hop(?x, ?y) :- edge(?x, ?y) .
            reach(?x, ?y) :- hop(?x, ?y) .
        }
        e(1, 2) .
        @use tc { edge: e } as a .
        @output a::reach .");
    let response = trace(&mut engine, "a::reach(1, 2) .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(proof.fact(), "a::reach(1, 2)");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["a::hop(1, 2)"]);
    assert_eq!(
        proof.rule().map(|rule| rule.text.as_str()),
        Some("a::reach(?x, ?y) :- a::hop(?x, ?y) .")
    );

    let fact = Fact::parse_loose("a::reach(to: 2)").expect("the text is a fact");
    let problem = engine
        .trace(&[fact])
        .expect_err("no declaration names the arguments");
    assert_eq!(
        problem.code(),
        codes::NAMED_ARGUMENTS_UNDECLARED,
        "{problem:?}"
    );
    assert_eq!(problem.field("predicate"), Some("a::reach"));

    let fact = Fact::parse_loose("a::reach(1, 2, 3)").expect("the text is a fact");
    for problem in [
        engine
            .check_traceable(std::slice::from_ref(&fact))
            .expect_err("the fact has an argument too many"),
        engine
            .trace(&[fact])
            .expect_err("the fact has an argument too many"),
    ] {
        assert_eq!(problem.code(), codes::FACT_ARITY, "{problem:?}");
        assert_eq!(problem.field("fact"), Some("a::reach(1, 2, 3)"));
    }

    // A path that names no predicate of the module is an unknown predicate.
    let fact = Fact::parse_loose("a::edge(1, 2)").expect("the text is a fact");
    let problem = engine
        .trace(&[fact])
        .expect_err("the module's input is the predicate `e`");
    assert_eq!(problem.code(), codes::UNKNOWN_PREDICATE, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some("a::edge"));
    assert!(problem.hints().is_empty(), "{problem:?}");

    // A name before the `::` that is no alias of the program is refused as in a program.
    let fact = Fact::parse_loose("tc::reach(1, 2)").expect("the text is a fact");
    let problem = engine
        .trace(&[fact])
        .expect_err("the alias of the `@use` is `a`");
    assert_eq!(problem.code(), codes::UNKNOWN_MODULE, "{problem:?}");
    assert_eq!(
        problem.notes(),
        ["the aliases in use are: a", "in the fact `tc::reach(1, 2)`"]
    );
}

/// A traced fact names what a module offers as the program does: an offered input stands for
/// the predicate bound to it, and a name of a module with a base IRI for the predicate under
/// that base.
#[test]
fn a_traced_fact_reads_an_offered_name_as_the_program_does() {
    let mut engine = Engine::new();
    engine
        .register_module(
            "lib",
            "@base <http://b.org/> . @input e . @output r, e . r(?x) :- e(?x) .",
        )
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "base(1) . @use lib { e: base } as a . @output a::r .",
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    let response = trace(&mut engine, "a::r(1) .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(proof.fact(), "<a::http://b.org/r>(1)");

    let response = trace(&mut engine, "a::e(1) .");
    let proof = response.proof(0).expect("the fact holds");
    assert_eq!(proof.fact(), "base(1)");
}

/// A trace writes a predicate whose name ends in `?` in angle brackets,
/// since a bare name has no `?`.
#[test]
fn predicates_that_end_in_a_question_mark_are_traced_in_brackets() {
    let mut engine = run("<plain?>(1) .
        <http://example.org/q?>(1) .
        r(?x) :- <plain?>(?x), <http://example.org/q?>(?x) .");
    let response = trace(&mut engine, "r(1) .");
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["<plain?>(1)", "<http://example.org/q?>(1)"]);
}

/// The names of a program's modules hold whichever method linked the program:
/// a predicate of a module is written as its path, and a traced fact names an offered input.
#[test]
fn a_path_is_written_after_every_change_of_the_program() {
    let mut engine = Engine::new();
    engine
        .register_module(
            "tc",
            "@input edge . @output reach, edge . reach(?x, ?y) :- edge(?x, ?y) .",
        )
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "e(1, 2) . @use tc { edge: e } as a . @output a::reach .",
        ))
        .expect("the program is set");
    let offered = |alias: &str| {
        Fact::parse_loose(&format!("{alias}::edge(1, 2)")).expect("the text is a fact")
    };

    // An extension keeps the modules of the program, and uses one itself.
    extend(&mut engine, "@use tc { edge: e } as b . @output b::reach .")
        .expect("the program is extended");
    for alias in ["a", "b"] {
        let path = format!("{alias}::reach");
        assert_eq!(engine.predicate_text(&path), path);
        engine
            .check_traceable(&[offered(alias)])
            .expect("the offered input stands for `e`");
    }

    // A setting links both programs again.
    engine.keep_import_columns().expect("the program is staged");
    for alias in ["a", "b"] {
        let path = format!("{alias}::reach");
        assert_eq!(engine.predicate_text(&path), path);
        engine
            .check_traceable(&[offered(alias)])
            .expect("the offered input stands for `e`");
    }
}

/// A fact that names a predicate of a module by its path is checked as any other fact of
/// that predicate.
#[test]
fn a_path_is_checked_as_the_predicate_that_it_names() {
    // An unread import can still give the predicate its number of arguments.
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", Vec::<u8>::new())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@module m { @output p . @import p from csv { resource: "p.csv" } . }
            @use m .
            @output m::p ."#,
        ))
        .expect("the program is set");

    let fact = Fact::parse_loose("m::p(1, 2)").expect("the text is a fact");
    engine
        .check_traceable(&[fact])
        .expect("the import of `m::p` is not read yet");

    // A predicate that is not kept in full is refused.
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"1,7\n2,2\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@module m {
                @output big .
                @import p from csv { resource: "p.csv", format: (int, int) } .
                big(?x) :- p(?x, ?n), ?n > 5 .
            }
            @use m .
            @output m::big ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let fact = Fact::parse_loose("m::p(2, 2)").expect("the text is a fact");
    let problem = engine
        .trace(&[fact])
        .expect_err("only the rows of `m::p` that the rule can use are kept");
    assert_eq!(problem.code(), codes::NOT_KEPT_IN_FULL, "{problem:?}");
}

/// A variable that the head combines with an aggregate is a group variable,
/// so a fact is traced to the matches of its own group.
#[test]
fn an_aggregate_is_traced_to_the_group_that_its_value_comes_from() {
    let mut engine = run("
        edge(a, b, 10) . edge(a, c, 10) . edge(a, d, 20) .
        load(?x, #count(?y) + ?w) :- edge(?x, ?y, ?w) .
    ");
    let response = trace(&mut engine, "load(a, 21) .");
    check(&mut engine, &response);
    let proof = response.proof(0).expect("the fact holds");
    let summary = proof.derivation().and_then(|derived| derived.aggregate);
    assert_eq!(summary.map(|summary| summary.matches), Some(1));
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(premises, ["edge(a, d, 20)"]);
}
