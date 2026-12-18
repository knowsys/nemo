//! Traces and explanation queries: a fetched fact traces to its bindings, and the rules and
//! remote premises of a rewritten program show as written,
//! never the transformation's own predicates.

use nemo::{
    codes,
    diagnostics::Diagnostic,
    engine::Engine,
    model::Fact,
    trace::{
        Proof,
        query::{
            EntriesQuery, EntryQuery, NodeResponse, QueryChildren, QueryNode,
            TableEntriesForTreeNodesQuery, TreeForTableQuery,
        },
    },
};

use crate::common::{Responder, parse_into};

use super::{
    ANCESTORS, ANCESTORS_GENERIC, generic_ancestors, parents, parents_generic, written_only,
};

/// Returns the facts of a query response's node, rendered, with whether each carries an entry
/// id.
///
/// The response must name nothing a transformation introduced.
fn node_facts(response: &[NodeResponse], address: &[usize]) -> Vec<(String, bool)> {
    let json = serde_json::to_string(response).expect("the response serializes");
    assert!(
        !json.contains("_query") && !json.contains("_bindings"),
        "a transformation's predicate shows: {json}"
    );
    let node = response
        .iter()
        .find(|node| node.address_in_tree == address)
        .unwrap_or_else(|| panic!("no node at {address:?}"));

    node.table_entries
        .entries
        .iter()
        .map(|entry| {
            (
                format!("{}({})", node.predicate, entry.term_tuple.join(", ")),
                entry.entry_id.is_some(),
            )
        })
        .collect()
}

/// A selection of facts by their terms.
fn selecting(terms: &str) -> Option<EntriesQuery> {
    Some(EntriesQuery {
        queries: vec![EntryQuery::Terms(terms.into())],
        pagination: None,
    })
}

#[test]
fn fetched_facts_trace_to_their_bindings() {
    let mut engine = Engine::new();
    let endpoint = parents();

    // A trace names facts by their written columns, so the import
    // passes must not prune the column no rule reads.
    engine
        .keep_import_columns()
        .expect("the engine has no program");
    let program = parse_into(&mut engine, ANCESTORS);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let fact = Fact::parse("parent(<urn:b>, <urn:c>) .").expect("parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof.rule().expect("a derived fact");
    let derivation = proof.derivation().expect("a derived fact");
    let premises: Vec<Proof<'_>> = proof.premises().collect();

    // The rule is the import directive, with a source position.
    assert!(
        rule.text.starts_with("@import parent(?c, ?p) from sparql"),
        "{}",
        rule.text
    );
    assert!(rule.source.is_some());

    // Its one premise is the binding row the endpoint was asked with.
    assert_eq!(premises.len(), 1);
    assert_eq!(premises[0].fact().to_string(), "anc(<urn:b>)");
    let mut bindings: Vec<(String, String)> = derivation
        .assignment
        .iter()
        .map(|binding| (binding.variable.clone(), binding.value.clone()))
        .collect();
    bindings.sort();
    assert_eq!(
        bindings,
        vec![
            ("?c".to_owned(), "<urn:b>".to_owned()),
            ("?p".to_owned(), "<urn:c>".to_owned()),
        ]
    );
}

#[test]
fn rewritten_rules_trace_as_written() {
    let mut engine = Engine::new();
    let endpoint = parents_generic();
    let program = parse_into(&mut engine, ANCESTORS_GENERIC);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let fact = Fact::parse("anc(<urn:c>) .").expect("parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    written_only(&response);
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof.rule().expect("a derived fact");
    let premises: Vec<Proof<'_>> = proof.premises().collect();

    // The rule as written, by its position among the written statements.
    assert_eq!(
        rule.text,
        "anc(?p) :- anc(?c), triple(?c, <urn:parent>, ?p) ."
    );
    assert_eq!(rule.rule, 2);

    // One premise per written literal: the local one derived, the remote
    // one matched at the endpoint.
    assert_eq!(premises.len(), 2);
    assert_eq!(premises[0].fact().to_string(), "anc(<urn:b>)");
    assert!(premises[0].rule().is_some());
    assert_eq!(
        premises[1].fact().to_string(),
        "triple(<urn:b>, <urn:parent>, <urn:c>)"
    );
    assert!(
        premises[1].derivation().is_none(),
        "a remote premise is a leaf"
    );
}

#[test]
fn values_the_endpoint_never_returned_show_as_written() {
    let fetcher = Responder::endpoint(|text| {
        assert!(text.starts_with("SELECT ?e ?n"), "{text}");
        String::from("?e\t?n\n<urn:e>\t<urn:n>\n")
    });
    let mut engine = Engine::new();
    let endpoint = fetcher;
    let program = parse_into(
        &mut engine,
        r#"
@import triple from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
} .
event(<urn:e>) .
next(?e, ?n) :- event(?e), triple(?e, <urn:p1>, ?stmt), triple(?stmt, <urn:p2>, ?n) .
@output next .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let fact = Fact::parse("next(<urn:e>, <urn:n>) .").expect("parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    written_only(&response);
    let proof = response.proof(0).expect("the fact holds");
    let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
    assert_eq!(
        premises,
        [
            "event(<urn:e>)",
            "triple(<urn:e>, <urn:p1>, ?stmt)",
            "triple(?stmt, <urn:p2>, <urn:n>)",
        ]
    );

    // The assignment lists what the run had, and ?stmt it never had.
    let mut variables: Vec<&str> = proof
        .derivation()
        .expect("a derived fact")
        .assignment
        .iter()
        .map(|binding| binding.variable.as_str())
        .collect();
    variables.sort_unstable();
    assert_eq!(variables, ["?e", "?n"]);
}

#[test]
fn a_rule_folded_into_its_import_traces_as_a_derivation() {
    let fetcher = Responder::endpoint(|text| {
        assert!(text.starts_with("SELECT ?e"), "{text}");
        String::from("?e\n<urn:x>\n")
    });
    let mut engine = Engine::new();
    let endpoint = fetcher;
    let program = parse_into(
        &mut engine,
        r#"
@import triple from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
} .
event(?e) :- triple(?e, <urn:type>, <urn:Event>) .
@output event .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let fact = Fact::parse("event(<urn:x>) .").expect("parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    written_only(&response);
    let proof = response.proof(0).expect("the fact holds");
    let rule = proof.rule().expect("a derived fact");
    let derivation = proof.derivation().expect("a derived fact");
    let premises: Vec<Proof<'_>> = proof.premises().collect();
    assert_eq!(
        rule.text,
        "event(?e) :- triple(?e, <urn:type>, <urn:Event>) ."
    );
    assert_eq!(derivation.step, 0, "the import was fetched while loading");
    assert_eq!(premises.len(), 1);
    assert_eq!(
        premises[0].fact().to_string(),
        "triple(<urn:x>, <urn:type>, <urn:Event>)"
    );
}

#[test]
fn predicates_a_transformation_introduced_cannot_be_traced() {
    let mut engine = Engine::new();
    let endpoint = parents_generic();
    let program = parse_into(&mut engine, ANCESTORS_GENERIC);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let rewritten = engine
        .program_revisions()
        .pop()
        .expect("the program is loaded")
        .text;
    let start = rewritten
        .find("triple_query_")
        .unwrap_or_else(|| panic!("the transformation made a predicate: {rewritten}"));
    let made = &rewritten[start..start + "triple_query_".len() + 8];
    let fact = Fact::parse(&format!("{made}(<urn:a>, <urn:b>) .")).expect("parses");
    let problem = engine.trace(&[fact]).expect_err("no such predicate");
    assert_eq!(problem.code(), codes::UNKNOWN_PREDICATE, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some(made));
}

/// A query answers with the facts that the run fetched,
/// and sends no request through the engine's client.
#[test]
fn a_query_sends_no_request() {
    let mut engine = generic_ancestors();
    let failing = Responder::failing_endpoint(|_| panic!("a query asks the endpoint"));
    let mut answer = None;
    failing
        .serve(&mut engine, |engine| {
            answer = Some(engine.tree_for_table(TreeForTableQuery {
                predicate: "anc".into(),
                table_entries: selecting("<urn:c>"),
            }));
            Ok::<(), Diagnostic>(())
        })
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let response = answer
        .expect("the query ran")
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let expansion = response.child_information.expect("an expansion");
    assert_eq!(expansion.rule.id, 2);
    assert_eq!(
        expansion.children[1].table_entries.entries[0].term_tuple,
        ["<urn:b>", "<urn:parent>", "<urn:c>"]
    );
}

/// A variable that only joins the atoms of one request gets no value from the endpoint,
/// and shows as it is written.
#[test]
fn a_variable_that_the_endpoint_kept_shows_as_written() {
    let endpoint = Responder::endpoint(|text| {
        assert!(
            !text.contains("?stmt WHERE"),
            "the request selects it: {text}"
        );
        "?x\t?y\n<urn:a>\t<urn:b>\n".to_owned()
    });
    let mut engine = load_served(
        r#"
        @import t from sparql { endpoint: <http://example.org/sparql> } .
        e(<urn:a>) .
        next(?x, ?y) :- e(?x), t(?x, <urn:p>, ?stmt), t(?stmt, <urn:q>, ?y) .
        @output next .
        "#,
        &endpoint,
    );
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "next".into(),
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 2,
                head_index: 0,
                children: Vec::new(),
            }),
        })
        .expect("the query answers");
    assert_eq!(
        node_facts(&response, &[]),
        [("next(<urn:a>, <urn:b>)".to_owned(), true)]
    );
    assert_eq!(
        node_facts(&response, &[1]),
        [("t(<urn:a>, <urn:p>, ?stmt)".to_owned(), false)]
    );
    assert_eq!(
        node_facts(&response, &[2]),
        [("t(?stmt, <urn:q>, <urn:b>)".to_owned(), false)]
    );
}

/// The endpoint evaluates a negated atom whose variables the request binds,
/// so the run never sees the facts that it excludes.
/// A node of the rule with the negated atom has only the premises of that rule's matches,
/// and not a fact that another rule fetched for the same atom.
#[test]
fn a_negated_atom_that_the_endpoint_evaluates_still_excludes() {
    let endpoint = Responder::endpoint(|text| {
        let mut body = "?x\t?y\n<urn:a>\t<urn:good>\n".to_owned();
        if !text.contains("NOT EXISTS") {
            body.push_str("<urn:a>\t<urn:bad>\n");
        }
        body
    });
    let mut engine = load_served(
        r#"
        @import t from sparql { endpoint: <http://example.org/sparql> } .
        e(<urn:a>) .
        all(?x, ?y) :- e(?x), t(?x, <urn:p>, ?y) .
        some(?x, ?y) :- e(?x), t(?x, <urn:p>, ?y), not t(?y, <urn:is>, <urn:excluded>) .
        @output all . @output some .
        "#,
        &endpoint,
    );
    assert!(
        endpoint
            .queries()
            .iter()
            .any(|text| text.contains("NOT EXISTS")),
        "the endpoint evaluates the negated atom"
    );
    let mut answer = |predicate: &str, rule: usize| {
        let response = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: predicate.into(),
                table_entries: None,
                child_information: Some(QueryChildren {
                    rule,
                    head_index: 0,
                    children: Vec::new(),
                }),
            })
            .expect("the query answers");
        node_facts(&response, &[1]).len()
    };
    assert_eq!(answer("all", 2), 2);
    assert_eq!(answer("some", 3), 1);
}

#[test]
fn shaped_queries_name_the_written_rules_of_a_rewritten_program() {
    let mut engine = generic_ancestors();
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "anc".into(),
            table_entries: selecting("<urn:c>"),
            // The recursive rule, the third written statement.
            child_information: Some(QueryChildren {
                rule: 2,
                head_index: 0,
                children: Vec::new(),
            }),
        })
        .expect("the query answers");
    assert_eq!(
        node_facts(&response, &[]),
        [("anc(<urn:c>)".to_owned(), true)]
    );
    assert_eq!(
        node_facts(&response, &[0]),
        [("anc(<urn:b>)".to_owned(), true)]
    );

    // The remote premise is not stored under the written predicate.
    assert_eq!(
        node_facts(&response, &[1]),
        [("triple(<urn:b>, <urn:parent>, <urn:c>)".to_owned(), false)]
    );
}

#[test]
fn shapeless_queries_expand_rewritten_rules_as_written() {
    let mut engine = generic_ancestors();
    let response = engine
        .tree_for_table(TreeForTableQuery {
            predicate: "anc".into(),
            table_entries: selecting("<urn:b>"),
        })
        .expect("the query answers");
    let json = serde_json::to_string(&response).expect("the response serializes");
    assert!(
        !json.contains("_query") && !json.contains("_bindings"),
        "a transformation's predicate shows: {json}"
    );
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose a rule");
    assert_eq!(expansion.rule.id, 2);

    // Only the written rule reads and writes anc: no binding rule.
    let above: Vec<usize> = response
        .possible_rules_above
        .iter()
        .map(|rule| rule.id)
        .collect();
    assert_eq!(above, [2]);
    let facts = |index: usize| -> Vec<(String, bool)> {
        let node = &expansion.children[index];
        node.table_entries
            .entries
            .iter()
            .map(|entry| {
                (
                    format!("{}({})", node.predicate, entry.term_tuple.join(", ")),
                    entry.entry_id.is_some(),
                )
            })
            .collect()
    };
    assert_eq!(facts(0), [("anc(<urn:a>)".to_owned(), true)]);
    assert_eq!(
        facts(1),
        [("triple(<urn:a>, <urn:parent>, <urn:b>)".to_owned(), false)]
    );
}

/// A premise whose facts the engine does not store has no entry ids to select by.
#[test]
fn remote_premises_take_no_entry_selectors() {
    let mut engine = generic_ancestors();
    let problem = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "anc".into(),
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 2,
                head_index: 0,
                children: vec![
                    QueryNode::default(),
                    QueryNode {
                        table_entries: Some(EntriesQuery {
                            queries: vec![EntryQuery::Entry(0)],
                            pagination: None,
                        }),
                        child_information: None,
                    },
                ],
            }),
        })
        .expect_err("a remote premise is not stored");
    assert_eq!(problem.code(), codes::ENTRIES_NOT_KEPT, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some("triple"));
}

/// Loads a program on an engine whose endpoint `endpoint` answers, and reasons.
fn load_served(source: &str, endpoint: &Responder) -> Engine {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, source);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    engine
}

/// A trace through an import that the user bound with a `where` atom, and that the filter
/// transformation narrowed, names the written import.
#[test]
fn a_narrowed_bound_import_traces_as_written() {
    let endpoint = Responder::endpoint(|_| String::from("?x\t?y\n<urn:1>\t<urn:3>\n"));
    let mut engine = load_served(
        r#"@import pair(?x, ?y) from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?x ?y WHERE { ?x <urn:linked> ?y }" } where left(?x) .
left(<urn:1>) .
linked(?x) :- pair(?x, <urn:3>) .
@output linked ."#,
        &endpoint,
    );

    let fact = Fact::parse("linked(<urn:1>) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    let premise = proof.premises().next().expect("one premise");
    let rule = premise
        .rule()
        .expect("a fetched fact is derived by its import");
    assert!(
        rule.text.starts_with("@import pair(?x, ?y)"),
        "{}",
        rule.text
    );
    assert!(!rule.text.contains("<urn:3>"), "{}", rule.text);
}

/// A fact of a predicate that a rule over an import derives traces as a fact of the program,
/// since the SPARQL transformation folds no rule into a predicate that has facts.
#[test]
fn a_fact_beside_a_rule_over_an_import_traces_as_input() {
    let endpoint = Responder::endpoint(|text| {
        if text.starts_with("SELECT ?e") {
            String::from("?e\n<urn:y>\n")
        } else {
            String::from("?s\t?p\t?o\n")
        }
    });
    let mut engine = load_served(
        r#"@import t from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
event(<urn:x>) .
event(?e) :- t(?e, <urn:P31>, <urn:Q1>) .
@output event ."#,
        &endpoint,
    );

    let fact = Fact::parse("event(<urn:x>) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    assert!(
        proof.rule().is_none(),
        "a fact of the program, not derived: {:?}",
        proof.rule().map(|rule| rule.text.clone())
    );
}
