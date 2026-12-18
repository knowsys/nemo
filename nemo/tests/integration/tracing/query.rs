//! The explanation view's queries: `tableEntriesForTreeNodes` lists the facts whose derivations
//! fit the shape that it is given, and `treeForTable` shapes a tree after the derivations of
//! the facts that it selects.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread::sleep,
    time::Duration,
};

use nemo::{
    codes,
    engine::{Engine, remote::Progress},
    telemetry::{EngineEvent, EventSink},
    trace::query::{
        EntriesQuery, EntryQuery, NodeResponse, Pagination, QueryChildren, QueryNode, TableEntries,
        TableEntriesForTreeNodesQuery, TreeForTableQuery, TreeForTableResponse,
    },
};

use crate::common::{TempDirectory, extend, parse, run};

/// A chain program: three edges, reach as their closure.
fn chain() -> Engine {
    run("
        edge(a, b) . edge(b, c) . edge(a, d) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ")
}

/// A selection of the given facts.
fn selecting(queries: Vec<EntryQuery>) -> Option<EntriesQuery> {
    Some(EntriesQuery {
        queries,
        pagination: None,
    })
}

/// A `treeForTable` query over a predicate, selecting the given
/// facts.
fn tree(predicate: &str, queries: Vec<EntryQuery>) -> TreeForTableQuery {
    TreeForTableQuery {
        predicate: predicate.into(),
        table_entries: selecting(queries),
    }
}

/// A node's facts, rendered.
fn rendered(predicate: &str, node: &TableEntries) -> Vec<String> {
    node.entries
        .iter()
        .map(|entry| format!("{predicate}({})", entry.term_tuple.join(", ")))
        .collect()
}

/// The facts of the tree node at the given address, rendered.
fn tree_facts(response: &TreeForTableResponse, address: &[usize]) -> Vec<String> {
    let mut node = response;
    for &index in address {
        node = &node
            .child_information
            .as_ref()
            .unwrap_or_else(|| panic!("no children above {address:?}"))
            .children[index];
    }

    rendered(&node.predicate, &node.table_entries)
}

/// The facts of the listed node at the given address, rendered.
fn node_facts(response: &[NodeResponse], address: &[usize]) -> Vec<String> {
    let node = response
        .iter()
        .find(|node| node.address_in_tree == address)
        .unwrap_or_else(|| panic!("no node at {address:?}"));
    rendered(&node.predicate, &node.table_entries)
}

#[test]
fn a_tree_query_expands_at_the_instant_of_the_run() {
    let mut engine = run("
        item(a) .
        stamped(?x, ?t) :- item(?x), ?t = NOW() .
        current(?x) :- stamped(?x, ?t), ?t = NOW() .
    ");

    // The clock moves on between reasoning and the query.
    sleep(Duration::from_millis(5));
    let response = engine
        .tree_for_table(tree("current", vec![EntryQuery::Terms("a".into())]))
        .expect("the query answers");
    assert!(
        response.child_information.is_some(),
        "the rule derives the fact"
    );
}

#[test]
fn a_tree_query_expands_to_the_asserted_edges() {
    let mut engine = chain();
    let response = engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, c".into())]))
        .expect("the query answers");

    // reach(a, c) comes only from the recursive rule; its premises
    // are reach(a, b) and edge(b, c), and reach(a, b) expands once
    // more to edge(a, b).
    assert_eq!(tree_facts(&response, &[]), ["reach(a, c)"]);
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose a rule");
    assert_eq!(expansion.rule.id, 4, "the recursive rule, statement 4");
    assert_eq!(expansion.rule.relevant_head_predicate.name, "reach");
    assert_eq!(
        expansion.rule.relevant_head_predicate.parameters,
        ["?x", "?z"]
    );
    assert_eq!(tree_facts(&response, &[1]), ["edge(b, c)"]);
    assert_eq!(tree_facts(&response, &[0]), ["reach(a, b)"]);
    assert_eq!(tree_facts(&response, &[0, 0]), ["edge(a, b)"]);

    // The asserted edge is not derivable by any rule: expansion
    // stops there.
    let leaf = &response.child_information.as_ref().unwrap().children[0]
        .child_information
        .as_ref()
        .unwrap()
        .children[0];
    assert!(leaf.child_information.is_none());
    let above: Vec<usize> = leaf
        .possible_rules_above
        .iter()
        .map(|rule| rule.id)
        .collect();
    assert_eq!(above, [3, 4], "edge feeds both reach rules");
    assert!(leaf.possible_rules_below.is_empty());
}

/// The predicates of a tree's nodes that are not expanded.
fn leaves(node: &TreeForTableResponse) -> Vec<&str> {
    match &node.child_information {
        Some(expansion) => expansion.children.iter().flat_map(leaves).collect(),
        None => vec![node.predicate.as_str()],
    }
}

/// A tree takes its shape from the derivation of its fact, so it ends at given facts,
/// also where the facts lie on a cycle and the recursive rule is written first.
#[test]
fn a_tree_follows_the_derivation_over_a_cycle() {
    let mut engine = run("
        edge(a, b) . edge(b, a) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
        reach(?x, ?y) :- edge(?x, ?y) .
    ");
    let response = engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, b".into())]))
        .expect("the query answers");
    let expansion = response.child_information.as_ref().expect("an expansion");
    assert_eq!(expansion.rule.id, 3, "the rule that derived the fact");
    assert_eq!(tree_facts(&response, &[0]), ["edge(a, b)"]);
    assert_eq!(leaves(&response), ["edge"]);

    // `reach(a, a)` needs `reach(a, b)`, which the other rule derived.
    let response = engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, a".into())]))
        .expect("the query answers");
    assert_eq!(leaves(&response), ["edge", "edge"]);
}

/// A fact with two derivations is explained by the one that derived it,
/// down to given facts, though its premises in both come from different rules.
#[test]
fn a_tree_follows_one_derivation_of_a_fact_with_two() {
    let mut engine = run("
        edge(a, b) . edge(b, d) . edge(a, x) . edge(x, c) . edge(c, d) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ");
    let response = engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, d".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["reach(a, d)"]);
    assert_eq!(tree_facts(&response, &[0]).len(), 1, "one way to `d`");
    assert!(
        leaves(&response).iter().all(|&leaf| leaf == "edge"),
        "{:?}",
        leaves(&response)
    );
}

/// Without a selection the tree is that of every fact of the predicate.
/// Each of them is traced for the shape, so the root of a large predicate stands alone.
#[test]
fn a_tree_without_a_selection_traces_a_bounded_number_of_facts() {
    let mut engine = run("e(a) . e(b) . p(?x) :- e(?x) .");
    let response = engine
        .tree_for_table(tree("p", Vec::new()))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["p(a)", "p(b)"]);
    assert_eq!(tree_facts(&response, &[0]), ["e(a)", "e(b)"]);

    // One fact more than the bound.
    let facts: String = (0..=1_000).map(|n| format!("e({n}) . ")).collect();
    let mut engine = run(&format!("{facts} p(?x) :- e(?x) ."));
    let response = engine
        .tree_for_table(tree("p", Vec::new()))
        .expect("the query answers");
    assert_eq!(response.table_entries.entries.len(), 1_001);
    assert!(response.child_information.is_none());
}

/// The number of a tree's nodes.
fn node_count(node: &TreeForTableResponse) -> usize {
    1 + node.child_information.as_ref().map_or(0, |expansion| {
        expansion.children.iter().map(node_count).sum()
    })
}

/// The number of levels of a tree.
fn level_count(node: &TreeForTableResponse) -> usize {
    1 + node.child_information.as_ref().map_or(0, |expansion| {
        expansion
            .children
            .iter()
            .map(level_count)
            .max()
            .unwrap_or(0)
    })
}

/// A tree is cut at a number of nodes and at a number of levels.
#[test]
fn a_tree_stays_within_its_bounds() {
    // Each fact needs the one before it twice, so its tree doubles on every level.
    let mut engine = run("f(0) . f(?m) :- f(?n), f(?k), ?n = ?k, ?m = ?n + 1, ?n < 40 .");
    let response = engine
        .tree_for_table(tree("f", vec![EntryQuery::Terms("40".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["f(40)"]);
    let nodes = node_count(&response);
    assert!((1024..1030).contains(&nodes), "{nodes} nodes");

    // The derivation of the last fact of a chain is as deep as the chain.
    let chain: String = (0..40)
        .map(|n| format!("next({n}, {}) . ", n + 1))
        .collect();
    let mut engine = run(&format!(
        "{chain} conn(0) . conn(?y) :- conn(?x), next(?x, ?y) ."
    ));
    let response = engine
        .tree_for_table(tree("conn", vec![EntryQuery::Terms("40".into())]))
        .expect("the query answers");
    assert_eq!(level_count(&response), 33);
}

/// A rule with two head atoms over one predicate is followed through the atom that a fact
/// is an instance of.
#[test]
fn a_tree_follows_the_head_atom_that_derived_its_fact() {
    let mut engine = run("knows(a, b) . friend(?x, ?y), friend(?y, ?x) :- knows(?x, ?y) .");
    let response = engine
        .tree_for_table(tree("friend", vec![EntryQuery::Terms("b, a".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["friend(b, a)"]);
    let expansion = response.child_information.as_ref().expect("an expansion");
    assert_eq!(expansion.rule.relevant_head_predicate_index, 1);
    assert_eq!(tree_facts(&response, &[0]), ["knows(a, b)"]);

    // The two facts come through different head atoms.
    let response = engine
        .tree_for_table(tree("friend", Vec::new()))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["friend(a, b)", "friend(b, a)"]);
    assert!(response.child_information.is_none());
}

/// A tree lists every match below a fact of an aggregate, also where the matches were
/// derived in different ways.
#[test]
fn a_tree_lists_every_match_below_an_aggregate() {
    let mut engine = run("q(0) . p(?x) :- q(?x) . p(5) . p(6) . total(#count(?x)) :- p(?x) .");
    let response = engine
        .tree_for_table(tree("total", vec![EntryQuery::Terms("3".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[0]), ["p(0)", "p(5)", "p(6)"]);
}

#[test]
fn a_rule_that_can_never_fire_explains_nothing() {
    let mut engine = run("
        r(a) .
        p(?x) :- r(?x), 1 > 2 .
        p(?x) :- r(?x) .
        never(?x) :- r(?x), 1 > 2 .
    ");
    let response = engine
        .tree_for_table(tree("p", vec![EntryQuery::Terms("a".into())]))
        .expect("the query answers");
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose a rule");
    assert_eq!(expansion.rule.id, 2, "the rule that fires, statement 2");

    let response = engine
        .tree_for_table(tree("never", Vec::new()))
        .expect("the query answers");
    assert!(tree_facts(&response, &[]).is_empty(), "no fact holds");
}

#[test]
fn a_shaped_query_filters_top_down() {
    let mut engine = chain();

    // Constrain the *premise* to edge(a, b): only reach facts
    // derived from it survive at the root.
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "reach".into(),
            table_entries: None,
            // The base rule: the fourth written statement.
            child_information: Some(QueryChildren {
                rule: 3,
                head_index: 0,
                children: vec![QueryNode {
                    table_entries: selecting(vec![EntryQuery::Terms("a, b".into())]),
                    child_information: None,
                }],
            }),
        })
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["reach(a, b)"]);
    assert_eq!(node_facts(&response, &[0]), ["edge(a, b)"]);

    // Parents come before their children.
    assert_eq!(response[0].address_in_tree, Vec::<usize>::new());
}

#[test]
fn a_root_without_a_shape_stands_alone() {
    let mut engine = chain();
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "reach".into(),
            table_entries: selecting(vec![EntryQuery::Terms("a, c".into())]),
            child_information: None,
        })
        .expect("the query answers");
    assert_eq!(response.len(), 1, "the server does not expand it");
    assert_eq!(node_facts(&response, &[]), ["reach(a, c)"]);
}

/// An engine that has run a program over the file `p.csv` of a directory.
fn over_file(directory: &TempDirectory, text: &str, program: &str) -> Engine {
    std::fs::write(directory.path().join("p.csv"), text).expect("the file writes");
    let mut engine = Engine::new();
    engine
        .set_import_directory(directory.path())
        .expect("the engine has no program");
    engine
        .set_program(parse(program))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    engine
}

/// A query reads what the run stored, also of an import that a rule's condition narrows,
/// and so answers after the source is gone.
#[test]
fn a_query_reads_only_what_the_run_stored() {
    let directory = TempDirectory::new();
    let mut engine = over_file(
        &directory,
        "1,60\n2,5\n3,70\n",
        "@import p from csv { resource: \"p.csv\", format: (int, int) } .
         big(?x) :- p(?x, ?y), ?y > 50 .
         @output big .",
    );
    std::fs::remove_file(directory.path().join("p.csv")).expect("the file is there");

    let response = engine
        .tree_for_table(tree("big", vec![EntryQuery::Terms("3".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["big(3)"]);
    assert_eq!(tree_facts(&response, &[0]), ["p(3, 70)"]);

    let response = engine
        .table_entries_for_tree_nodes(by_rule("big", 1))
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["big(1)", "big(3)"]);
    assert_eq!(node_facts(&response, &[0]), ["p(1, 60)", "p(3, 70)"]);
}

/// An argument that the run did not store, since no rule reads its value,
/// shows as the term that the rule has in its place.
#[test]
fn a_value_that_the_run_left_out_shows_as_written() {
    let directory = TempDirectory::new();
    let mut engine = over_file(
        &directory,
        "1,a,60\n2,b,5\n",
        "@import p from csv { resource: \"p.csv\", format: (int, string, int) } .
         big(?x) :- p(?x, ?name, ?y), ?y > 50 .
         @output big .",
    );
    let response = engine
        .table_entries_for_tree_nodes(by_rule("big", 1))
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[0]), ["p(1, ?name, 60)"]);
    assert_eq!(response[1].table_entries.entries[0].entry_id, None);
}

/// A node of an import has the rows that the run stored of it.
/// It says that more exist only where the run stored the rows without one of their arguments,
/// so that the node cannot list them.
#[test]
fn a_node_of_an_import_has_the_stored_rows() {
    let alone = |program: &str| {
        let directory = TempDirectory::new();
        let mut engine = over_file(&directory, "1,a,60\n2,b,5\n", program);
        let response = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: "p".into(),
                table_entries: None,
                child_information: None,
            })
            .expect("the query answers");
        let more = response[0].table_entries.pagination.more_entries_exist;
        (node_facts(&response, &[]), more)
    };

    // The rule's condition leaves out a row, and the rule reads every argument.
    let (facts, more) = alone(
        "@import p from csv { resource: \"p.csv\", format: (int, string, int) } .
         big(?x, ?name) :- p(?x, ?name, ?y), ?y > 50 .
         @output big .",
    );
    assert_eq!(facts, ["p(1, \"a\", 60)"]);
    assert!(!more);

    // No rule reads the second argument.
    let (facts, more) = alone(
        "@import p from csv { resource: \"p.csv\", format: (int, string, int) } .
         big(?x) :- p(?x, _, ?y), ?y > 50 .
         @output big .",
    );
    assert!(facts.is_empty());
    assert!(more);
}

/// A rule that no output needs derived nothing, so a query over it lists nothing.
#[test]
fn a_rule_that_the_run_left_out_explains_nothing() {
    let mut engine = run("e(1) . a(?x) :- e(?x) . out(?x) :- e(?x) . @output out .");
    let response = engine
        .table_entries_for_tree_nodes(by_rule("a", 1))
        .expect("the query answers");
    assert!(node_facts(&response, &[]).is_empty());
    assert!(node_facts(&response, &[0]).is_empty());
    assert!(!response[0].table_entries.pagination.more_entries_exist);
}

/// A fact has the one derivation that a trace finds for it:
/// one match where the head leaves out a variable, and no match of another rule.
#[test]
fn a_fact_shows_its_one_derivation() {
    let mut engine = run("
        e(1, 10) . e(1, 20) . e(1, 30) .
        some(?x) :- e(?x, ?y) .
        a(1) . b(1) . b(2) .
        both(?x) :- a(?x) .
        both(?x) :- b(?x) .
    ");
    let response = engine
        .table_entries_for_tree_nodes(by_rule("some", 3))
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["some(1)"]);
    assert_eq!(node_facts(&response, &[0]).len(), 1);

    // The first rule derived `both(1)`, so the second one only explains `both(2)`.
    let response = engine
        .table_entries_for_tree_nodes(by_rule("both", 8))
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["both(2)"]);
    assert_eq!(node_facts(&response, &[0]), ["b(2)"]);
}

/// A fact of an aggregate shows every match of its group, whatever the aggregate function,
/// and a rule with two body literals shows the premises of every match in both children.
#[test]
fn every_aggregate_shows_the_matches_of_its_group() {
    let mut engine = run("
        e(1, 10) . e(1, 20) . e(1, 30) . e(2, 5) .
        w(5) . w(10) . w(20) . w(30) .
        count(?x, #count(?y)) :- e(?x, ?y) .
        max(?x, #max(?y)) :- e(?x, ?y) .
        min(?x, #min(?y)) :- e(?x, ?y) .
        sum(?x, #sum(?y)) :- e(?x, ?y) .
        join(?x, #count(?y)) :- e(?x, ?y), w(?y) .
    ");
    let edges = ["e(1, 10)", "e(1, 20)", "e(1, 30)"];
    for (predicate, terms) in [
        ("count", "1, 3"),
        ("max", "1, 30"),
        ("min", "1, 10"),
        ("sum", "1, 60"),
        ("join", "1, 3"),
    ] {
        let response = engine
            .tree_for_table(tree(predicate, vec![EntryQuery::Terms(terms.into())]))
            .expect("the query answers");
        assert_eq!(tree_facts(&response, &[0]), edges, "{predicate}");
        if predicate == "join" {
            assert_eq!(tree_facts(&response, &[1]), ["w(10)", "w(20)", "w(30)"]);
        }
    }
}

/// A shape goes on below an aggregate, and an aggregate may lie below another rule.
#[test]
fn a_shape_goes_through_an_aggregate() {
    let mut engine = run("
        s(1, 10) . s(1, 20) . s(2, 5) .
        e(?x, ?y) :- s(?x, ?y) .
        count(?x, #count(?y)) :- e(?x, ?y) .
        many(?x) :- count(?x, ?n), ?n > 1 .
    ");
    let expanded = |rule: usize, child: QueryNode| QueryNode {
        table_entries: None,
        child_information: Some(QueryChildren {
            rule,
            head_index: 0,
            children: vec![child],
        }),
    };
    let query = TableEntriesForTreeNodesQuery {
        predicate: "many".into(),
        table_entries: None,
        child_information: expanded(5, expanded(4, expanded(3, QueryNode::default())))
            .child_information,
    };
    let response = engine
        .table_entries_for_tree_nodes(query)
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["many(1)"]);
    assert_eq!(node_facts(&response, &[0]), ["count(1, 2)"]);
    assert_eq!(node_facts(&response, &[0, 0]), ["e(1, 10)", "e(1, 20)"]);
    assert_eq!(node_facts(&response, &[0, 0, 0]), ["s(1, 10)", "s(1, 20)"]);

    // The tree that the engine shapes goes the same way.
    let response = engine
        .tree_for_table(tree("many", vec![EntryQuery::Terms("1".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[0, 0, 0]), ["s(1, 10)", "s(1, 20)"]);
}

/// A request may give a shape with more levels than the engine gives a tree.
#[test]
fn a_shape_may_be_deeper_than_a_tree() {
    let chain: String = (0..50)
        .map(|n| format!("next({n}, {}) . ", n + 1))
        .collect();
    let mut engine = run(&format!(
        "{chain} conn(0) . conn(?y) :- conn(?x), next(?x, ?y) ."
    ));
    let mut shape = QueryNode::default();
    for _ in 0..40 {
        shape = QueryNode {
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 51,
                head_index: 0,
                children: vec![shape],
            }),
        };
    }
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "conn".into(),
            table_entries: selecting(vec![EntryQuery::Terms("50".into())]),
            child_information: shape.child_information,
        })
        .expect("the query answers");
    assert_eq!(node_facts(&response, &[]), ["conn(50)"]);
    assert_eq!(node_facts(&response, &[0; 40]), ["conn(10)"]);
}

/// Facts that share a premise all fit a shape that goes on below that premise.
#[test]
fn facts_with_a_shared_premise_fit_a_shape_below_it() {
    let mut engine = run("
        base(1) . mark(a) . mark(b) . mark(c) .
        mid(?x) :- base(?x) .
        top(?x, ?m) :- mid(?x), mark(?m) .
    ");
    let expanded = |rule: usize, children: Vec<QueryNode>| QueryChildren {
        rule,
        head_index: 0,
        children,
    };
    let below = QueryNode {
        table_entries: None,
        child_information: Some(expanded(4, vec![QueryNode::default()])),
    };
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "top".into(),
            table_entries: None,
            child_information: Some(expanded(5, vec![below])),
        })
        .expect("the query answers");

    assert_eq!(
        node_facts(&response, &[]),
        ["top(1, a)", "top(1, b)", "top(1, c)"]
    );
    assert_eq!(node_facts(&response, &[0]), ["mid(1)"]);
    assert_eq!(node_facts(&response, &[0, 0]), ["base(1)"]);
}

/// A fact of a group with more matches than a query traces may fit by one of the others,
/// so its node lists it or says that more exist.
#[test]
fn a_fact_is_not_ruled_out_by_a_part_of_its_group() {
    let edges: String = (0..1_500).map(|n| format!("e(1, {n}) . ")).collect();
    let mut engine = run(&format!("{edges} degree(?x, #count(?y)) :- e(?x, ?y) ."));

    for selected in ["1, 0", "1, 700", "1, 1499"] {
        let response = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: "degree".into(),
                table_entries: None,
                child_information: Some(QueryChildren {
                    rule: 1_500,
                    head_index: 0,
                    children: vec![QueryNode {
                        table_entries: selecting(vec![EntryQuery::Terms(selected.into())]),
                        child_information: None,
                    }],
                }),
            })
            .expect("the query answers");
        let root = &response[0].table_entries;
        assert!(
            !root.entries.is_empty() || root.pagination.more_entries_exist,
            "`e({selected})` is a match of the fact"
        );
    }
}

/// A fact of an aggregate over drawn values has a tree with the matches of its group.
#[test]
fn a_fact_of_an_aggregate_over_drawn_values_has_a_tree() {
    let mut engine = run("
        e(a, 1, 10) . e(a, 2, 10) . e(b, 3, 20) .
        load(?x, #sum(?w * RAND()) + ?z) :- e(?x, ?w, ?z) .
    ");
    let response = engine
        .tree_for_table(tree(
            "load",
            vec![EntryQuery::Entry(0), EntryQuery::Entry(1)],
        ))
        .expect("the query answers");

    assert_eq!(response.table_entries.entries.len(), 2);
    let expansion = response.child_information.expect("the facts are traced");
    assert_eq!(expansion.children[0].table_entries.entries.len(), 3);
}

/// A fact is a fact of the head atom whose constants it has.
#[test]
fn a_fact_belongs_to_the_head_atom_with_its_constants() {
    let mut engine = run("q(1) . p(?x, a), p(?x, b) :- q(?x) .");
    let by_head = |engine: &mut Engine, head_index: usize| {
        let response = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: "p".into(),
                table_entries: None,
                child_information: Some(QueryChildren {
                    rule: 1,
                    head_index,
                    children: Vec::new(),
                }),
            })
            .expect("the query answers");
        node_facts(&response, &[])
    };
    assert_eq!(by_head(&mut engine, 0), ["p(1, a)"]);
    assert_eq!(by_head(&mut engine, 1), ["p(1, b)"]);

    let response = engine
        .tree_for_table(tree("p", vec![EntryQuery::Terms("1, b".into())]))
        .expect("the query answers");
    let expansion = response.child_information.expect("the fact is derived");
    assert_eq!(expansion.rule.relevant_head_predicate_index, 1);
}

/// A query traces facts until the root's slice is full,
/// and a bounded number of them after the start of that slice.
/// A node says that more facts exist unless the query traced every stored fact.
#[test]
fn a_query_traces_a_slice_or_a_bounded_number_of_facts() {
    let facts: String = (0..1_500).map(|n| format!("e({n}) . ")).collect();
    let mut engine = run(&format!("{facts} p(?x) :- e(?x) ."));
    let mut answer = |pagination: Option<Pagination>| {
        let query = TableEntriesForTreeNodesQuery {
            table_entries: Some(EntriesQuery {
                queries: Vec::new(),
                pagination,
            }),
            ..by_rule("p", 1_500)
        };
        let response = engine
            .table_entries_for_tree_nodes(query)
            .expect("the query answers");
        let node = |index: usize| {
            let table = &response[index].table_entries;
            (table.entries.len(), table.pagination.more_entries_exist)
        };
        (node(0), node(1))
    };

    let (root, child) = answer(Some(Pagination {
        start: 0,
        count: 20,
    }));
    assert_eq!(root, (20, true));
    assert!(child.0 >= 20 && child.0 < 100 && child.1, "{child:?}");
    let (root, _) = answer(Some(Pagination {
        start: 40,
        count: 20,
    }));
    assert_eq!(root, (20, true));
    let (root, child) = answer(None);
    assert_eq!((root, child), ((1_000, true), (1_000, true)));

    let (root, _) = answer(Some(Pagination {
        start: 1_200,
        count: 20,
    }));
    assert_eq!(root, (20, true));
    let (root, _) = answer(Some(Pagination {
        start: 1_490,
        count: 20,
    }));
    assert_eq!(root, (10, false));
}

/// A program whose rule notes each node with an edge,
/// and counts the node's edges and adds one to the sum of their weights.
fn loads() -> Engine {
    run("
        edge(a, b, 1) . edge(a, c, 2) . edge(b, c, 5) .
        seen(?x), load(?x, #count(?y), #sum(?w) + 1) :- edge(?x, ?y, ?w) .
    ")
}

/// A node query over the rule of [loads], which is statement 3:
/// the root has the facts of the head atom with the given index that `root` selects,
/// and its child the edges that `premise` selects.
fn loads_query(
    head_index: usize,
    root: Vec<EntryQuery>,
    premise: Vec<EntryQuery>,
) -> TableEntriesForTreeNodesQuery {
    TableEntriesForTreeNodesQuery {
        predicate: ["seen", "load"][head_index].into(),
        table_entries: selecting(root),
        child_information: Some(QueryChildren {
            rule: 3,
            head_index,
            children: vec![QueryNode {
                table_entries: selecting(premise),
                child_information: None,
            }],
        }),
    }
}

/// An aggregate's value belongs to a group of matches.
/// A node that an aggregate rule expands has the facts of the groups with a match among its
/// child's facts, each with the value over its whole group.
#[test]
fn an_aggregate_rule_expands_to_the_matches_of_its_groups() {
    let mut engine = loads();
    let mut answer = |root: &[&str], premise: &[&str]| {
        let selection = |facts: &[&str]| -> Vec<EntryQuery> {
            let terms = facts.iter().map(|&terms| EntryQuery::Terms(terms.into()));
            terms.collect()
        };
        let query = loads_query(1, selection(root), selection(premise));
        let response = engine
            .table_entries_for_tree_nodes(query)
            .unwrap_or_else(|problem| panic!("{problem:?}"));
        (node_facts(&response, &[]), node_facts(&response, &[0]))
    };

    let (loads, edges) = answer(&[], &[]);
    assert_eq!(loads, ["load(a, 2, 4)", "load(b, 1, 6)"]);
    assert_eq!(edges, ["edge(a, b, 1)", "edge(a, c, 2)", "edge(b, c, 5)"]);

    // One edge of a group keeps the group's fact.
    let (loads, edges) = answer(&[], &["a, b, 1"]);
    assert_eq!(loads, ["load(a, 2, 4)"]);
    assert_eq!(edges, ["edge(a, b, 1)"]);

    // A fact has every match of its group.
    let (loads, edges) = answer(&["a, 2, 4"], &[]);
    assert_eq!(loads, ["load(a, 2, 4)"]);
    assert_eq!(edges, ["edge(a, b, 1)", "edge(a, c, 2)"]);
}

/// An aggregate rule explains the facts that it derives, each by the matches of its group.
/// A variable that the head combines with an aggregate forms the groups too.
#[test]
fn an_aggregate_rule_explains_its_own_facts_by_their_groups() {
    let mut engine = run("
        edge(a, b, 10) . edge(a, c, 10) . edge(a, d, 20) . load(a, 7) .
        load(?x, #count(?y) + ?w) :- edge(?x, ?y, ?w) .
    ");
    let mut answer = |root: Vec<EntryQuery>| {
        let query = TableEntriesForTreeNodesQuery {
            table_entries: selecting(root),
            ..by_rule("load", 4)
        };
        let response = engine
            .table_entries_for_tree_nodes(query)
            .unwrap_or_else(|problem| panic!("{problem:?}"));
        (node_facts(&response, &[]), node_facts(&response, &[0]))
    };

    // The rule does not derive `load(a, 7)`.
    let (loads, edges) = answer(Vec::new());
    assert_eq!(loads, ["load(a, 12)", "load(a, 21)"]);
    assert_eq!(edges.len(), 3);

    // The edges of weight 10 are another group of `a`.
    let (loads, edges) = answer(vec![EntryQuery::Terms("a, 21".into())]);
    assert_eq!(loads, ["load(a, 21)"]);
    assert_eq!(edges, ["edge(a, d, 20)"]);
}

/// A fact of a head atom without an aggregate has one match, also beside an aggregate.
#[test]
fn a_head_atom_beside_an_aggregate_expands_by_single_matches() {
    let mut engine = loads();
    let query = loads_query(0, Vec::new(), vec![EntryQuery::Terms("b, c, 5".into())]);
    let response = engine
        .table_entries_for_tree_nodes(query)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]), ["seen(b)"]);
    assert_eq!(node_facts(&response, &[0]), ["edge(b, c, 5)"]);
}

#[test]
fn a_tree_query_expands_through_an_aggregate_rule() {
    let mut engine = loads();
    let response = engine
        .tree_for_table(tree("load", vec![EntryQuery::Terms("a, 2, 4".into())]))
        .expect("the query answers");
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose the aggregate rule");
    assert_eq!(expansion.rule.id, 3);
    assert_eq!(expansion.rule.relevant_head_predicate_index, 1);
    assert_eq!(
        tree_facts(&response, &[0]),
        ["edge(a, b, 1)", "edge(a, c, 2)"]
    );
}

/// Two existential rules that read each other's predicates: statement 2 makes `p(1, _:0)`
/// and `b(_:0)`, and statement 3 makes `out(1, _:1)` and `b(_:1)`.
fn witnesses() -> Engine {
    run("
        out(1, 2) . p(1, 2) .
        p(?x, !v), b(!v) :- out(?x, ?y) .
        out(?x, !w), b(!w) :- p(?x, ?y) .
    ")
}

/// A node query over statement 3 of [witnesses], through the head atom with the given index.
fn witnesses_query(head_index: usize) -> TableEntriesForTreeNodesQuery {
    TableEntriesForTreeNodesQuery {
        predicate: ["out", "b"][head_index].into(),
        table_entries: None,
        child_information: Some(QueryChildren {
            rule: 3,
            head_index,
            children: Vec::new(),
        }),
    }
}

/// A node that an existential rule expands has the stored facts with the nulls that the rule
/// made, each with one match.
#[test]
fn an_existential_rule_expands_to_the_facts_that_it_made() {
    let mut engine = witnesses();
    let response = engine
        .table_entries_for_tree_nodes(witnesses_query(0))
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    // `out(1, 2)` has no null, so the rule did not make it.
    assert_eq!(node_facts(&response, &[]), ["out(1, _:1)"]);
    let premises = node_facts(&response, &[0]);
    assert_eq!(premises.len(), 1);
    assert!(premises[0].starts_with("p(1, "), "{premises:?}");
    assert!(
        response[0].table_entries.entries[0].entry_id.is_some(),
        "the fact is the stored one"
    );
}

/// A head atom without a variable of the body is found through the null that it shares
/// with the rule's other head atom.
#[test]
fn a_head_atom_of_nulls_only_is_found_through_the_other_head_atom() {
    let mut engine = witnesses();
    let response = engine
        .table_entries_for_tree_nodes(witnesses_query(1))
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    // `b(_:0)` belongs to the other rule.
    assert_eq!(node_facts(&response, &[]), ["b(_:1)"]);
    assert_eq!(node_facts(&response, &[0]).len(), 1);
}

/// A fact of a head atom of nulls only has the premises of the match that made its null,
/// which is found through the fact of the rule's other head atom with that null.
#[test]
fn a_fact_of_nulls_only_has_the_premises_of_its_own_match() {
    let mut engine = run("r(1) . r(2) . p(?x, !v), q(!v) :- r(?x) .");
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "q".into(),
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 2,
                head_index: 1,
                children: Vec::new(),
            }),
        })
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]).len(), 2);
    assert_eq!(node_facts(&response, &[0]), ["r(1)", "r(2)"]);

    // The fact with the null of `p(2, _)` comes from `r(2)`.
    let stored = stored_facts(&mut engine, "p");
    let null = stored
        .iter()
        .find_map(|fact| fact.strip_prefix("p(2, ")?.strip_suffix(')'))
        .expect("the rule made a fact for 2");
    let response = engine
        .tree_for_table(tree("q", vec![EntryQuery::Terms(null.to_owned())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[0]), ["r(2)"]);
}

/// A fact that a condition over a drawn value let through has its derivation,
/// whatever value the function draws when the fact is traced.
#[test]
fn a_condition_over_a_drawn_value_does_not_hide_a_fact() {
    let items: String = (0..40).map(|n| format!("item({n}) . ")).collect();
    let mut engine = run(&format!(
        "{items} sample(?x) :- item(?x), ?r = RAND(), ?r < 0.5 . out(?x) :- sample(?x) ."
    ));
    let stored = stored_facts(&mut engine, "sample").len();
    assert!(stored > 0 && stored < 40, "the test needs a part: {stored}");

    for (predicate, rule) in [("sample", 40), ("out", 41)] {
        let response = engine
            .table_entries_for_tree_nodes(by_rule(predicate, rule))
            .unwrap_or_else(|problem| panic!("{problem:?}"));
        assert_eq!(node_facts(&response, &[]).len(), stored, "{predicate}");
        assert_eq!(node_facts(&response, &[0]).len(), stored, "{predicate}");
        assert!(!response[0].table_entries.pagination.more_entries_exist);
    }
}

/// A given fact can satisfy the head of an existential rule, but the rule does not derive it.
#[test]
fn an_existential_rule_does_not_explain_a_fact_without_a_null() {
    let mut engine = run("
        person(a) . person(b) . parent(b, c) .
        parent(?x, !y) :- person(?x) .
    ");
    let response = engine
        .table_entries_for_tree_nodes(by_rule("parent", 3))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]), ["parent(a, _:0)"]);
    assert_eq!(node_facts(&response, &[0]), ["person(a)"]);
}

#[test]
fn a_tree_query_expands_through_an_existential_rule() {
    let mut engine = run("person(a) . parent(?x, !y) :- person(?x) .");
    let stored = engine
        .tree_for_table(tree("parent", Vec::new()))
        .expect("the query answers");
    let id = stored.table_entries.entries[0]
        .entry_id
        .expect("stored facts carry ids");
    let response = engine
        .tree_for_table(tree("parent", vec![EntryQuery::Entry(id)]))
        .expect("the query answers");
    let expansion = response
        .child_information
        .as_ref()
        .expect("the server chose the existential rule");
    assert_eq!(expansion.rule.id, 1);
    assert_eq!(tree_facts(&response, &[0]), ["person(a)"]);

    // The number of the null names it too.
    let response = engine
        .tree_for_table(tree("parent", vec![EntryQuery::Terms("a, _:0".into())]))
        .expect("the query answers");
    assert_eq!(tree_facts(&response, &[]), ["parent(a, _:0)"]);
}

/// A rule with a head term over a variable that a condition assigns explains the fact that it
/// derived, and not a given fact.
#[test]
fn a_head_term_over_an_assigned_variable_is_computed() {
    let mut engine = run("b(3, 20) . out(3, 0) . out(?x, ?z + 1) :- b(?x, ?y), ?z = ?y * 2 .");
    let response = engine
        .table_entries_for_tree_nodes(by_rule("out", 2))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]), ["out(3, 41)"]);
}

/// A fact of an aggregate over drawn values has every match of its group.
#[test]
fn an_aggregate_over_drawn_values_reads_the_stored_facts() {
    let mut engine =
        run("e(a, 1) . e(a, 2) . e(b, 5) . load(?x, #sum(?w * RAND())) :- e(?x, ?w) .");
    let stored = stored_facts(&mut engine, "load");
    assert_eq!(stored.len(), 2);
    let response = engine
        .table_entries_for_tree_nodes(by_rule("load", 3))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]), stored);
    assert_eq!(
        node_facts(&response, &[0]),
        ["e(a, 1)", "e(a, 2)", "e(b, 5)"]
    );
}

/// The conditions of a rule that do not need its drawn value still hold for a premise,
/// also through a variable that a condition assigns.
#[test]
fn a_rule_that_draws_a_value_keeps_its_other_conditions() {
    let mut engine = run("
        b(3, 20) . b(3, 1) . q(99) .
        out(?x, ?id) :- b(?x, ?y), ?z = ?y + 1, ?z > 5, ~q(?z), ?id = UUID() .
    ");
    let stored = stored_facts(&mut engine, "out");
    assert_eq!(stored.len(), 1);
    let response = engine
        .table_entries_for_tree_nodes(by_rule("out", 3))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(node_facts(&response, &[]), stored);
    assert_eq!(node_facts(&response, &[0]), ["b(3, 20)"]);
}

/// The stored facts of a predicate, as a node query without a shape lists them.
fn stored_facts(engine: &mut Engine, predicate: &str) -> Vec<String> {
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: predicate.into(),
            table_entries: None,
            child_information: None,
        })
        .expect("the query answers");
    node_facts(&response, &[])
}

/// A node that a rule with a drawn value expands has the stored facts,
/// each with a match that agrees with the fact on its other terms.
#[test]
fn a_rule_that_draws_a_value_expands_to_the_stored_facts() {
    // In a head term, in an assignment, and in an assignment that a condition reads.
    for rule in [
        "out(?x, ?y * RAND()) :- b(?x, ?y) .",
        "out(?x, ?r) :- b(?x, ?y), ?r = ?y * RAND() .",
        "out(?x, ?y) :- b(?x, ?y), ?r = RAND(), ?r < 2.0 .",
    ] {
        let mut engine = run(&format!("b(3, 20) . b(3, 50) . b(4, 7) . {rule}"));
        let stored = stored_facts(&mut engine, "out");
        assert_eq!(stored.len(), 3, "{rule}");

        let response = engine
            .table_entries_for_tree_nodes(by_rule("out", 3))
            .unwrap_or_else(|problem| panic!("{rule}: {problem:?}"));
        assert_eq!(node_facts(&response, &[]), stored, "{rule}");
        let premises = node_facts(&response, &[0]);
        assert!(premises.contains(&"b(4, 7)".to_owned()), "{rule}");
        assert!(
            premises.iter().any(|fact| fact.starts_with("b(3, ")),
            "{rule}"
        );
        assert!(
            response[0]
                .table_entries
                .entries
                .iter()
                .all(|entry| entry.entry_id.is_some()),
            "{rule}: the facts are the stored ones"
        );
    }
}

/// A premise shows the value of an anonymous variable that is nested in a pattern.
#[test]
fn a_premise_with_a_nested_anonymous_variable_expands() {
    let mut engine = run("p((1, 2)) . p((3, 4)) . q(?x) :- p((?x, _)) .");
    let response = engine
        .tree_for_table(tree("q", vec![EntryQuery::Terms("1".into())]))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(tree_facts(&response, &[]), ["q(1)"]);
    assert_eq!(tree_facts(&response, &[0]), ["p((1, 2))"]);
}

#[test]
fn negated_literals_list_their_predicate() {
    let mut engine = run("
        node(a) . node(b) . node(c) . edge(a, b) .
        isolated(?x) :- node(?x), ~edge(?x, ?y), ~edge(?z, ?x) .
    ");
    let response = engine
        .tree_for_table(tree("isolated", vec![EntryQuery::Terms("c".into())]))
        .expect("the query answers");
    let expansion = response.child_information.as_ref().expect("an expansion");
    let body: Vec<&str> = expansion
        .rule
        .body_predicates
        .iter()
        .map(|atom| atom.name.as_str())
        .collect();
    assert_eq!(body, ["node", "~edge", "~edge"]);

    // The listings follow the positive premise, each holding the
    // negated predicate's facts with their entry ids.
    assert_eq!(expansion.children.len(), 3);
    assert_eq!(tree_facts(&response, &[0]), ["node(c)"]);
    for listing in [1, 2] {
        assert_eq!(tree_facts(&response, &[listing]), ["edge(a, b)"]);
        let node = &expansion.children[listing];
        assert_eq!(node.table_entries.entries[0].entry_id, Some(0));
        assert!(node.possible_rules_above.is_empty());
    }

    // A listing pages and selects, but takes no expansion.
    let shaped = |listing: QueryNode| TableEntriesForTreeNodesQuery {
        predicate: "isolated".into(),
        table_entries: None,
        child_information: Some(QueryChildren {
            rule: 4,
            head_index: 0,
            children: vec![QueryNode::default(), listing],
        }),
    };
    let response = engine
        .table_entries_for_tree_nodes(shaped(QueryNode {
            table_entries: Some(EntriesQuery {
                queries: Vec::new(),
                pagination: Some(Pagination { start: 0, count: 0 }),
            }),
            child_information: None,
        }))
        .expect("the query answers");
    let listing = response
        .iter()
        .find(|node| node.address_in_tree == [1])
        .expect("the first listing");
    assert!(listing.table_entries.entries.is_empty());
    assert!(listing.table_entries.pagination.more_entries_exist);
    let refusal = engine
        .table_entries_for_tree_nodes(shaped(QueryNode {
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 3,
                head_index: 0,
                children: Vec::new(),
            }),
        }))
        .expect_err("a listing is not expanded");
    assert_eq!(refusal.code(), codes::NEGATED_EXPANSION);
}

#[test]
fn pagination_is_honest() {
    let mut engine = chain();
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "edge".into(),
            table_entries: Some(EntriesQuery {
                queries: Vec::new(),
                pagination: Some(Pagination { start: 0, count: 2 }),
            }),
            child_information: None,
        })
        .expect("the query answers");
    let root = &response[0].table_entries;
    assert_eq!(root.entries.len(), 2);
    assert!(root.pagination.more_entries_exist);
    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "edge".into(),
            table_entries: Some(EntriesQuery {
                queries: Vec::new(),
                pagination: Some(Pagination { start: 2, count: 2 }),
            }),
            child_information: None,
        })
        .expect("the query answers");
    let root = &response[0].table_entries;
    assert_eq!(root.entries.len(), 1);
    assert_eq!(root.pagination.start, 2);
    assert!(!root.pagination.more_entries_exist);
}

#[test]
fn entry_ids_select_the_same_fact() {
    let mut engine = chain();
    let by_terms = engine
        .tree_for_table(tree("edge", vec![EntryQuery::Terms("b, c".into())]))
        .expect("the query answers");
    let id = by_terms.table_entries.entries[0]
        .entry_id
        .expect("stored facts carry ids");
    let by_id = engine
        .tree_for_table(tree("edge", vec![EntryQuery::Entry(id)]))
        .expect("the query answers");
    assert_eq!(
        by_id.table_entries.entries[0].term_tuple,
        by_terms.table_entries.entries[0].term_tuple
    );
}

#[test]
fn selections_that_do_not_fit_are_refused() {
    let mut engine = chain();
    let refusal = engine
        .tree_for_table(tree("edge", vec![EntryQuery::Terms("a, (".into())]))
        .expect_err("the terms do not parse");
    assert_eq!(refusal.code(), codes::NOT_TERMS);
    let refusal = engine
        .tree_for_table(tree("edge", vec![EntryQuery::Terms("a".into())]))
        .expect_err("one term for two columns");
    assert_eq!(refusal.code(), codes::SELECTOR_ARITY);
    let refusal = engine
        .tree_for_table(tree("edge", vec![EntryQuery::Entry(99)]))
        .expect_err("no such entry");
    assert_eq!(refusal.code(), codes::UNKNOWN_ENTRY);
}

/// A selection names a null by its number, and is refused for a blank node without a null,
/// at the top of a term or inside a structure.
#[test]
fn a_selection_refuses_an_unknown_blank_node() {
    let directory = TempDirectory::new();
    let mut engine = over_file(
        &directory,
        "1,a\n2,b\n",
        "@import p from csv { resource: \"p.csv\" } .
         q(?y) :- p(1, ?y) .
         @output q .",
    );
    for terms in ["1, _:zz", "1, (_:zz, b)"] {
        let refusal = engine
            .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
                predicate: "q".into(),
                table_entries: None,
                child_information: Some(QueryChildren {
                    rule: 1,
                    head_index: 0,
                    children: vec![QueryNode {
                        table_entries: selecting(vec![EntryQuery::Terms(terms.into())]),
                        child_information: None,
                    }],
                }),
            })
            .expect_err("no null has the label");
        assert_eq!(refusal.code(), codes::UNKNOWN_BLANK_NODE, "{terms}");
    }
}

#[test]
fn rules_are_found_by_their_statement_id() {
    let mut engine = chain();
    let rule = engine.written_rule(4).expect("statement 4 is a rule");
    assert_eq!(rule.text, "reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .");
    let source = rule.source.expect("the rule has a source");
    assert_eq!((source.file.as_str(), source.line), ("test.rls", 4));
    assert!(engine.written_rule(0).is_none(), "statement 0 is a fact");
    assert!(engine.written_rule(99).is_none());

    // The query names the same rule.
    let response = engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, c".into())]))
        .expect("the query answers");
    assert_eq!(
        response
            .child_information
            .expect("an expansion")
            .rule
            .string_representation,
        rule.text
    );
}

/// A query changes nothing: the engine's program, results, reports and traces are as before,
/// and it reasons on from where it was.
#[test]
fn a_query_leaves_the_engine_as_it_was() {
    let mut engine = chain();
    let revisions = engine.program_revisions();
    let reports = engine.reports().len();
    let derived = engine.derived_fact_count();
    let trace = |engine: &mut Engine| {
        let fact = nemo::model::Fact::parse("reach(a, c) .").expect("the fact parses");
        let response = engine.trace(&[fact]).expect("tracing answers");
        serde_json::to_string(&response).expect("the response serializes")
    };
    let traced = trace(&mut engine);

    engine
        .tree_for_table(tree("reach", vec![EntryQuery::Terms("a, c".into())]))
        .expect("the query answers");

    assert_eq!(engine.program_revisions(), revisions);
    assert_eq!(engine.reports().len(), reports);
    assert_eq!(engine.derived_fact_count(), derived);
    assert_eq!(trace(&mut engine), traced);
    let predicates: Vec<String> = engine
        .predicates()
        .into_iter()
        .map(|info| info.name)
        .collect();
    assert_eq!(predicates, ["edge", "reach"]);

    extend(&mut engine, "edge(c, e) .").expect("the extension loads");
    engine.reason().expect("reasoning continues");
    // reach(c, e), reach(b, e) and reach(a, e).
    assert_eq!(engine.rows("reach").expect("reach").len(), derived + 3);
}

#[test]
fn queries_hold_no_memory() {
    let mut engine = chain();
    let before = engine.memory_bytes();
    let query = || tree("reach", vec![EntryQuery::Terms("a, c".into())]);
    for _ in 0..5 {
        engine.tree_for_table(query()).expect("the query answers");
    }

    // The first queries may build arrangements.
    let after_one = engine.memory_bytes();
    for _ in 0..5 {
        engine.tree_for_table(query()).expect("the query answers");
    }

    assert_eq!(
        engine.memory_bytes(),
        after_one,
        "repeated queries hold no extra memory (started at {before})"
    );
}

/// A node query for the facts of a predicate, with every fact,
/// expanded by the rule with the given statement index.
fn by_rule(predicate: &str, rule: usize) -> TableEntriesForTreeNodesQuery {
    TableEntriesForTreeNodesQuery {
        predicate: predicate.into(),
        table_entries: None,
        child_information: Some(QueryChildren {
            rule,
            head_index: 0,
            children: Vec::new(),
        }),
    }
}

/// A node query is refused while a run is suspended for data from the network, as a trace is,
/// and the run stays suspended.
#[test]
fn a_node_query_is_refused_while_a_run_is_suspended() {
    let mut engine = run("a(1) . b(?x) :- a(?x) .");
    extend(
        &mut engine,
        r#"@import r from csv { resource: "https://example.org/r.csv" } . c(?x) :- r(?x) ."#,
    )
    .expect("the extension is accepted");
    let progress = engine.start_reason().expect("the run starts");
    let Progress::Suspended(pending) = progress else {
        panic!("the run needs the extension's data");
    };

    let refusal = engine
        .table_entries_for_tree_nodes(by_rule("b", 1))
        .expect_err("a run is suspended");
    assert_eq!(refusal.code(), codes::PENDING_UPDATES, "{refusal:?}");
    assert_eq!(
        engine.pending_requests(),
        pending,
        "the run is still suspended"
    );
}

/// A sink that counts the events it receives.
struct Counting(AtomicUsize);

impl EventSink<EngineEvent> for Counting {
    fn record(&self, _event: &EngineEvent) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A node query records no telemetry.
#[test]
fn a_node_query_records_no_telemetry() {
    let counting = Arc::new(Counting(AtomicUsize::new(0)));
    let mut engine = Engine::new();
    engine.set_telemetry(counting.clone());
    engine
        .register_resource("p.csv", b"1,5\n2,6\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@import p from csv { resource: \"p.csv\", format: (int, int) } .
             q(?a) :- p(?a, 5) .
             @output q .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let before = counting.0.load(Ordering::Relaxed);

    engine
        .table_entries_for_tree_nodes(by_rule("q", 1))
        .expect("the query answers");
    assert_eq!(counting.0.load(Ordering::Relaxed), before);
}
