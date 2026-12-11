//! Tests of the query text: brackets around nested operands, and the forms of every pattern.

use spargebra::{Query, SparqlParser};

use super::*;

/// Returns a parsed `SELECT` query.
fn parsed(text: &str) -> Query {
    SparqlParser::new()
        .parse_query(text)
        .unwrap_or_else(|problem| panic!("the query is valid: {problem}\n{text}"))
}

/// Returns the text that a query is written as.
fn written(query: &Query) -> String {
    let Query::Select {
        dataset,
        pattern,
        base_iri,
    } = query
    else {
        panic!("the query is a SELECT: {query}");
    };
    let text = QueryText {
        base: base_iri.as_ref().map(|iri| iri.as_str()),
        dataset: dataset.as_ref(),
        pattern,
    };

    text.to_string()
}

/// Returns the text of the query that filters `?a ?b ?c` by a condition.
fn filtered(condition: &str) -> String {
    format!("SELECT ?a WHERE {{ ?a ?b ?c FILTER({condition}) }}")
}

/// An operand that is an arithmetic operator, a sign or a negation is written in brackets,
/// and the text parses back to the query.
#[test]
fn a_nested_operand_is_written_in_brackets() {
    for (condition, expected) in [
        ("(?a + ?b) * ?c > ?a", "((?a + ?b) * ?c > ?a)"),
        ("?a - (?b - ?c) > ?a", "(?a - (?b - ?c) > ?a)"),
        ("?a / (?b * ?c) > ?a", "(?a / (?b * ?c) > ?a)"),
        ("?a * (?b + ?c) = ?a", "(?a * (?b + ?c) = ?a)"),
        ("-(?a + ?b) < ?c", "(-(?a + ?b) < ?c)"),
        ("+(-?a) < ?c", "(+(-?a) < ?c)"),
        ("!(!(?a = ?b))", "!(!(?a = ?b))"),
        ("!(?a + ?b)", "!(?a + ?b)"),
    ] {
        let query = parsed(&filtered(condition));
        let text = written(&query);

        assert!(
            text.contains(&format!("FILTER({expected})")),
            "{condition}: {text}"
        );
        assert_eq!(parsed(&text), query, "{condition}: {text}");
    }
}

/// An operand that is no operator of these kinds is written without brackets of its own.
#[test]
fn other_operands_are_written_as_they_are() {
    for (condition, expected) in [
        ("?a + ?b > ?c", "(?a + ?b > ?c)"),
        ("-?a < ?c", "(-?a < ?c)"),
        ("!(?a = ?b)", "!(?a = ?b)"),
        ("!BOUND(?a)", "!BOUND(?a)"),
        ("STRLEN(?a) * ?b > ?c", "(STRLEN(?a) * ?b > ?c)"),
        ("(?a = ?b) || !(?b = ?c)", "((?a = ?b) || !(?b = ?c))"),
    ] {
        let query = parsed(&filtered(condition));
        let text = written(&query);

        assert!(
            text.contains(&format!("FILTER({expected})")),
            "{condition}: {text}"
        );
        assert_eq!(parsed(&text), query, "{condition}: {text}");
    }
}

/// A computed value keeps its brackets in a `BIND`, a projection, an ordering and an aggregate.
#[test]
fn nested_operands_keep_their_brackets_wherever_an_expression_stands() {
    for (query, expected) in [
        (
            "SELECT ?n WHERE { ?a ?b ?c BIND(?a - (?b - ?c) AS ?n) }",
            "?a - (?b - ?c) AS ?n",
        ),
        (
            "SELECT (?a * (?b + ?c) AS ?n) WHERE { ?a ?b ?c }",
            "(?a * (?b + ?c) AS ?n)",
        ),
        (
            "SELECT ?a WHERE { ?a ?b ?c } ORDER BY DESC(?a / (?b * ?c))",
            "DESC(?a / (?b * ?c))",
        ),
        (
            "SELECT (SUM(?a * (?b + ?c)) AS ?n) WHERE { ?a ?b ?c }",
            "SUM(?a * (?b + ?c))",
        ),
        (
            "SELECT ?a WHERE { ?a ?b ?c OPTIONAL { ?a ?d ?e FILTER(-(?c + ?e) < ?b) } }",
            "FILTER((-(?c + ?e) < ?b))",
        ),
        (
            "SELECT ?a WHERE { ?a ?b ?c FILTER NOT EXISTS { ?a ?d ?e FILTER(!(!(?c = ?e))) } }",
            "FILTER(!(!(?c = ?e)))",
        ),
    ] {
        let text = written(&parsed(query));

        assert!(text.contains(expected), "{query}: {text}");
    }
}

/// A query in which no operator has an operator of these kinds as an operand is written as
/// `spargebra` writes it, in every form of pattern and with every modifier.
#[test]
fn queries_without_nested_operands_are_written_as_spargebra_writes_them() {
    for text in [
        "SELECT * WHERE { ?s ?p ?o }",
        "BASE <http://example.org/> SELECT ?s WHERE { ?s <p> <o> }",
        "SELECT DISTINCT ?s ?o FROM <urn:g> FROM NAMED <urn:n> WHERE { ?s <urn:p> ?o }",
        "SELECT REDUCED ?s WHERE { ?s ?p ?o } ORDER BY ?s DESC(?o) OFFSET 2 LIMIT 5",
        "SELECT ?s WHERE { ?s ?p ?o } LIMIT 3",
        "SELECT ?s WHERE { ?s ?p ?o } OFFSET 3",
        "SELECT ?s ?o WHERE { ?s <urn:p>/<urn:q>* ?o . ?s ^<urn:r>|!(<urn:a>|<urn:b>) ?o }",
        "SELECT ?s ?v WHERE { ?s <urn:p> ?o OPTIONAL { ?o <urn:q> ?v } }",
        "SELECT ?s ?v WHERE { ?s <urn:p> ?o OPTIONAL { ?o <urn:q> ?v FILTER(?v > ?o) } }",
        "SELECT ?s WHERE { { ?s <urn:p> ?o } UNION { ?s <urn:q> ?o } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o MINUS { ?s <urn:q> ?o } }",
        "SELECT ?s WHERE { GRAPH ?g { ?s <urn:p> ?o } GRAPH <urn:g> { ?s <urn:q> ?o } }",
        "SELECT ?s WHERE { SERVICE <urn:e> { ?s <urn:p> ?o } SERVICE SILENT ?e { ?s ?p ?o } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o VALUES (?s ?o) { (<urn:a> 1) (UNDEF \"x\"@en) } }",
        "SELECT ?s ?n WHERE { ?s <urn:p> ?o BIND(?o + 1 AS ?n) FILTER(?n > 2 && ?o != 3) }",
        "SELECT ?s (STRLEN(STR(?o)) AS ?n) WHERE { ?s <urn:p> ?o }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { ?o <urn:q> ?v FILTER(BOUND(?v)) } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { ?o <urn:q> ?v BIND(?v AS ?w) } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { SELECT ?o WHERE { ?o <urn:q> ?v } LIMIT 2 } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o FILTER(?o IN (1, 2) || sameTerm(?s, <urn:a>)) }",
        "SELECT ?s WHERE { ?s <urn:p> ?o FILTER(EXISTS { ?o <urn:q> ?v } && !BOUND(?x)) }",
        "SELECT ?s WHERE { ?s <urn:p> ?o FILTER NOT EXISTS { ?o <urn:q> ?v } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o FILTER(IF(?o > 1, COALESCE(?x, ?o), -?o) <= +?o) }",
        "SELECT ?s WHERE { ?s <urn:p> ?o FILTER(<urn:f>(?o, 1) >= ?o * 2) }",
        "SELECT (?o + 1 AS ?n) (?n * 2 AS ?m) WHERE { ?s <urn:p> ?o }",
        "SELECT ?m ?n WHERE { ?s <urn:p> ?o BIND(?o + 1 AS ?n) BIND(?n * 2 AS ?m) }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { ?o <urn:q> ?v OPTIONAL { ?v <urn:r> ?w } } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { ?o <urn:q> ?v MINUS { ?v <urn:r> ?w } } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o { ?o <urn:q> ?v GRAPH <urn:g> { ?v <urn:r> ?w } } }",
        "SELECT ?s WHERE { { ?s <urn:p> ?o } UNION { ?s <urn:q> ?o } OPTIONAL { ?o <urn:r> ?w } }",
        "SELECT ?s WHERE { GRAPH ?g { ?s <urn:p> ?o FILTER(?o > 1) } SERVICE <urn:e> { ?s ?p ?v BIND(?v AS ?w) } }",
        "SELECT ?s WHERE { ?s <urn:p> ?o VALUES ?o { 1 2 } FILTER(?o NOT IN (3, 4)) }",
        "SELECT * WHERE { ?s ?p ?o } ORDER BY ASC(?s) DESC(STRLEN(STR(?o)))",
    ] {
        let query = parsed(text);

        assert_eq!(written(&query), query.to_string(), "{text}");
    }
}

/// Aggregates are written as `spargebra` writes them.
#[test]
fn aggregates_are_written_as_spargebra_writes_them() {
    for text in [
        "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }",
        "SELECT ?s (COUNT(DISTINCT *) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s",
        "SELECT ?s (SUM(?o) AS ?n) (MAX(DISTINCT ?o) AS ?m) WHERE { ?s ?p ?o } GROUP BY ?s",
        "SELECT ?s (GROUP_CONCAT(?o; SEPARATOR = \", \") AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s",
        "SELECT ?s (GROUP_CONCAT(DISTINCT ?o; SEPARATOR = \"|\") AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s",
        "SELECT ?s (SAMPLE(?o) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s HAVING(AVG(?o) > 2)",
        "SELECT (MIN(?o) AS ?n) WHERE { ?s ?p ?o } GROUP BY (STR(?s))",
        "SELECT ?s (SUM(?o + 1) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s ?p HAVING(COUNT(*) > 1)",
        "SELECT ?s WHERE { ?s <urn:p> ?o { SELECT ?o (COUNT(*) AS ?n) WHERE { ?o ?q ?v } GROUP BY ?o } }",
    ] {
        let query = parsed(text);

        assert_eq!(written(&query), query.to_string(), "{text}");
    }
}

/// A value that the projection computes beside an `EXISTS` form is written as a `BIND`,
/// and the text parses back to the query.
#[test]
fn a_value_computed_beside_an_exists_form_is_bound_in_the_pattern() {
    let query =
        parsed("SELECT (?o + 1 AS ?n) (EXISTS { ?s <urn:q> ?v } AS ?e) WHERE { ?s <urn:p> ?o }");
    let text = written(&query);

    assert!(text.contains("BIND(?o + "), "{text}");
    assert_eq!(parsed(&text), query, "{text}");
}

/// A subquery that is all of a query's pattern keeps its own modifiers,
/// and the query keeps its own.
#[test]
fn a_subquery_keeps_its_modifiers() {
    for text in [
        "SELECT ?x WHERE { { SELECT ?x WHERE { ?x <urn:p> ?a } LIMIT 100 } } LIMIT 10",
        "SELECT ?x WHERE { { SELECT ?x ?a WHERE { ?x <urn:p> ?a } ORDER BY ?a LIMIT 5 } }",
        "SELECT ?x WHERE { { SELECT DISTINCT ?x ?a WHERE { ?x <urn:p> ?a } } }",
        "SELECT DISTINCT ?x WHERE { { SELECT ?x WHERE { ?x <urn:p> ?a } OFFSET 3 } }",
        "SELECT ?x WHERE { { SELECT DISTINCT ?x WHERE { ?x ?p ?o } ORDER BY ?x OFFSET 1 } }",
        "SELECT ?x WHERE { { SELECT ?x WHERE { ?x <urn:p> ?a } ORDER BY ?a } } ORDER BY ?x",
        "SELECT ?x (?a + 1 AS ?n) WHERE { { SELECT ?x ?a WHERE { ?x <urn:p> ?a } ORDER BY ?a LIMIT 5 } } OFFSET 2",
    ] {
        let query = parsed(text);
        let written = written(&query);

        assert_eq!(parsed(&written), query, "{text}: {written}");
    }
}

/// A nested group keeps its braces where its `FILTER`, `OPTIONAL`, `MINUS` or `BIND` would
/// apply to more than the group without them.
#[test]
fn a_nested_group_keeps_its_braces() {
    for text in [
        "SELECT ?x WHERE { { ?x <urn:p> ?a FILTER(!BOUND(?b)) } ?x <urn:q> ?b }",
        "SELECT ?x WHERE { { ?x <urn:p> ?a FILTER(!BOUND(?b)) } OPTIONAL { ?x <urn:q> ?b } }",
        "SELECT ?x WHERE { { ?x <urn:p> ?a FILTER(!BOUND(?b)) } MINUS { ?x <urn:q> ?b } }",
        "SELECT ?x WHERE { { ?x <urn:p> ?a FILTER(!BOUND(?b)) } BIND(?a AS ?b) }",
        "SELECT ?x WHERE { ?x <urn:p> ?a OPTIONAL { { ?x <urn:q> ?b FILTER(?b > ?a) } } }",
        "SELECT ?x WHERE { ?x <urn:p> ?a OPTIONAL { { ?x <urn:q> ?b FILTER(BOUND(?a)) } FILTER(?b > ?a) } }",
        "SELECT ?x WHERE { ?x <urn:p> ?y { ?z <urn:q> ?w OPTIONAL { ?z <urn:r> ?y } ?z <urn:s> ?v } }",
        "SELECT ?x WHERE { ?x <urn:p> ?y { ?z <urn:q> ?w MINUS { ?z <urn:r> ?y } ?z <urn:s> ?v } }",
        "SELECT ?x WHERE { ?x <urn:p> ?y { ?z <urn:q> ?w BIND(?w AS ?y) ?z <urn:s> ?v } }",
    ] {
        let query = parsed(text);
        let written = written(&query);

        assert_eq!(parsed(&written), query, "{text}: {written}");
    }
}

/// A nested group that joins plain elements is written without braces of its own,
/// since a join of three patterns is the same in either grouping.
/// A filtered group among them keeps its braces.
#[test]
fn a_nested_join_of_plain_elements_is_written_without_braces() {
    let query = parsed(
        "SELECT ?x WHERE { ?x <urn:p> ?y { { ?z <urn:q> ?w FILTER(!BOUND(?y)) } ?z <urn:s> ?v } }",
    );

    assert_eq!(
        written(&query),
        "SELECT ?x WHERE { ?x <urn:p> ?y . { ?z <urn:q> ?w . FILTER(!BOUND(?y)) } ?z <urn:s> ?v . }"
    );
}
