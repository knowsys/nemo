//! Tests of the pipeline: its written revision, commits, transformation lists, and fresh names.

use super::*;

use crate::model::{
    Atom, Directive, Fact, Identifier, ImportDirective, Literal, OutputDirective, Rule, SourceId,
    Span, Term, Variable,
};

/// Returns the fact `predicate(value) .`.
fn fact(predicate: &str, value: i64) -> Statement {
    Statement::Fact(Fact::new(
        Identifier::bare(predicate),
        vec![Term::integer(value)],
    ))
}

/// Returns the rule `head(?x) :- body(?x) .`.
fn rule(head: &str, body: &str) -> Statement {
    let variable = || Term::variable(Variable::universal("x"));

    Statement::Rule(Rule::new(
        vec![Atom::new(Identifier::bare(head), vec![variable()])],
        vec![Literal::Positive(Atom::new(
            Identifier::bare(body),
            vec![variable()],
        ))],
    ))
}

/// Returns the pipeline of a program of three statements, and its written revision.
fn loaded() -> (Pipeline, RevisionId) {
    let pipeline = Pipeline::new(Program::new(vec![
        fact("edge", 1),
        rule("reach", "edge"),
        fact("edge", 2),
    ]));
    let written = pipeline.written();

    (pipeline, written)
}

/// The written revision is the program that the pipeline was created with.
#[test]
fn the_written_revision_is_the_given_program() {
    let (pipeline, revision) = loaded();
    assert_eq!(
        pipeline.program(revision).to_string(),
        "edge(1) .\nreach(?x) :- edge(?x) .\nedge(2) ."
    );
}

/// A commit without changes keeps every statement,
/// and its revision counts as run by its transformation.
#[test]
fn keeping_is_the_default() {
    let (mut pipeline, revision) = loaded();
    let before = pipeline.revision_statements(revision).to_vec();
    let commit = pipeline.commit("noop");
    let after = commit.finish();
    assert_eq!(pipeline.revision_statements(after), before);
    assert!(pipeline.ran("noop"));
}

/// A replacement takes the place of the statement it replaces,
/// which the pipeline still has.
#[test]
fn replacing_preserves_position() {
    let (mut pipeline, revision) = loaded();
    let ids = pipeline.revision_statements(revision).to_vec();

    let mut commit = pipeline.commit("rewrite");
    let new = commit.replace(ids[1], rule("reach", "link"));
    let after = commit.finish();

    let live = pipeline.revision_statements(after).to_vec();
    assert_eq!(live, vec![ids[0], new, ids[2]]);

    // The pipeline still has the replaced version.
    assert_eq!(
        pipeline.statement(ids[1]).to_string(),
        "reach(?x) :- edge(?x) ."
    );
}

/// A new statement without a span gets the span of the statement whose place it takes,
/// and keeps a span of its own.
#[test]
fn a_new_statement_takes_the_span_of_its_place() {
    let file = SourceId::new(0);
    let span = Span {
        file,
        start: 10,
        end: 30,
    };
    let mut spanned = rule("reach", "edge");
    spanned.set_span(Some(span));
    let mut pipeline = Pipeline::new(Program::new(vec![spanned]));
    let revision = pipeline.written();
    let ids = pipeline.revision_statements(revision).to_vec();

    let mut commit = pipeline.commit("normalize");
    let new = commit.replace(ids[0], rule("reach", "link"));
    let own = Span {
        file,
        start: 0,
        end: 5,
    };
    let mut spanned = rule("step", "edge");
    spanned.set_span(Some(own));
    let added = commit.add(spanned, new);
    commit.finish();

    assert_eq!(pipeline.statement(new).span(), Some(span));
    assert_eq!(pipeline.statement(added).span(), Some(own));
}

/// An added statement stands before the statement whose place it takes,
/// and at the end if that statement is not live.
#[test]
fn adding_places_a_statement_before_its_place() {
    let (mut pipeline, revision) = loaded();
    let ids = pipeline.revision_statements(revision).to_vec();

    let mut commit = pipeline.commit("normalize");
    let step = commit.add(rule("step", "edge"), ids[1]);
    commit.remove(ids[2]);
    let last = commit.add(fact("edge", 3), ids[2]);
    let after = commit.finish();

    let live = pipeline.revision_statements(after).to_vec();
    assert_eq!(live, vec![ids[0], step, ids[1], last]);

    // The pipeline still has the removed version.
    assert_eq!(pipeline.statement(ids[2]).to_string(), "edge(2) .");
}

/// A transformation that replaces every rule by `reach(?x) :- name(?x) .`,
/// where `name` is the transformation's
/// name.
struct RenameBodies(&'static str);

impl Transformation for RenameBodies {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        self.0
    }

    fn apply(&self, commit: &mut Commit<'_>) {
        for id in commit.ids() {
            if matches!(commit.statement(id), Statement::Rule(_)) {
                commit.replace(id, rule("reach", self.0));
            }
        }
    }

    fn recover_proof(&self, _: &(), _: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        unreachable!("the pipeline's tests trace nothing")
    }
}

/// The transformations of a list run in list order,
/// each over what the transformation before it wrote.
#[test]
fn transformations_run_in_list_order() {
    let (mut pipeline, _) = loaded();
    let mut transformations = Transformations::new();
    transformations.push(RenameBodies("alpha"));
    transformations.push(RenameBodies("beta"));

    let revision = pipeline.apply(&transformations);
    assert!(pipeline.ran("alpha") && pipeline.ran("beta"));
    assert_eq!(pipeline.transformation(revision), Some("beta"));
    assert_eq!(
        pipeline.program(revision).to_string(),
        "edge(1) .\nreach(?x) :- beta(?x) .\nedge(2) ."
    );
}

/// A transformation is inserted directly before or after the named transformation.
#[test]
fn transformation_lists_support_insertion() {
    let mut transformations = Transformations::new();
    transformations.push(RenameBodies("normalize"));
    transformations.push(RenameBodies("validate"));
    transformations.insert_before("validate", RenameBodies("custom"));
    transformations.insert_after("normalize", RenameBodies("early"));
    assert_eq!(
        transformations.names(),
        vec!["normalize", "early", "custom", "validate"]
    );
}

/// Inserting a transformation beside a name that no transformation has panics.
#[test]
#[should_panic(expected = "there is no transformation named `missing`")]
fn inserting_beside_an_unknown_transformation_panics() {
    let mut transformations = Transformations::new();
    transformations.push(RenameBodies("normalize"));
    transformations.insert_before("missing", RenameBodies("x"));
}

/// A transformation that requires other transformations and changes the program through a function.
struct RequiringTransformation {
    /// The transformation's name.
    name: &'static str,
    /// The transformations it requires.
    requires: &'static [&'static str],
    /// The rewrite.
    rewrite: fn(&mut Commit<'_>),
}

impl Transformation for RequiringTransformation {
    type TransformationRecord = ();

    fn name(&self) -> &'static str {
        self.name
    }

    fn requires(&self) -> &'static [&'static str] {
        self.requires
    }

    fn apply(&self, commit: &mut Commit<'_>) {
        (self.rewrite)(commit);
    }

    fn recover_proof(&self, _: &(), _: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
        unreachable!("the pipeline's tests trace nothing")
    }
}

/// A transformation that rewrites nothing and requires the given transformations.
fn idle(name: &'static str, requires: &'static [&'static str]) -> RequiringTransformation {
    RequiringTransformation {
        name,
        requires,
        rewrite: |_| {},
    }
}

/// A transformation listed before a transformation that it requires panics.
#[test]
#[should_panic(
    expected = "the `late` transformation requires the `early` transformation before it"
)]
fn a_transformation_before_what_it_requires_panics() {
    let (mut pipeline, _) = loaded();
    let mut transformations = Transformations::new();
    transformations.push(idle("late", &["early"]));
    transformations.push(idle("early", &[]));
    let _ = pipeline.apply(&transformations);
}

/// A transformation listed after the transformations that it requires runs.
#[test]
fn a_transformation_after_what_it_requires_runs() {
    let (mut pipeline, _) = loaded();
    let mut transformations = Transformations::new();
    transformations.push(idle("early", &[]));
    transformations.push(idle("late", &["early"]));
    pipeline.apply(&transformations);
    assert!(pipeline.ran("late"));
}

/// A fresh name is its stem and a hash of what the predicate stands for,
/// so it is the same in every program, whatever else a transformation names.
#[test]
fn fresh_names_follow_what_the_predicate_stands_for() {
    let mut pipeline = Pipeline::new(Program::new(vec![rule("reach", "edge")]));
    let mut commit = pipeline.commit("fold");
    assert_eq!(commit.fresh("part", "b"), Identifier::bare("part_29622ee9"));
    assert_eq!(commit.fresh("part", "a"), Identifier::bare("part_296230c0"));

    let mut pipeline = Pipeline::new(Program::new(vec![rule("reach", "edge")]));
    let mut commit = pipeline.commit("fold");
    assert_eq!(commit.fresh("part", "a"), Identifier::bare("part_296230c0"));
}

/// Fresh names skip the names in use, and a name once returned counts as used.
#[test]
fn fresh_names_avoid_every_name_in_use() {
    let mut pipeline = Pipeline::new(Program::new(vec![
        fact("part_296230c0", 1),
        rule("reach", "part_296230c0_2"),
    ]));
    let mut commit = pipeline.commit("fold");
    assert_eq!(
        commit.fresh("part", "a"),
        Identifier::bare("part_296230c0_3")
    );
    assert_eq!(
        commit.fresh("part", "a"),
        Identifier::bare("part_296230c0_4")
    );
    assert_eq!(
        commit.fresh("other", "a"),
        Identifier::bare("other_296230c0")
    );
}

/// Returns the directive `@output predicate .`.
fn output(predicate: &str) -> Statement {
    Statement::Directive(Directive::Output(OutputDirective {
        predicates: vec![Identifier::bare(predicate)],
        span: None,
    }))
}

/// The protected predicates of a commit are the declared outputs of its input,
/// or, if it declares none, the predicates that its rules and facts give facts.
#[test]
fn a_commit_says_which_predicates_are_protected() {
    let (mut pipeline, _) = loaded();
    let commit = pipeline.commit("prune");
    assert!(commit.is_protected("reach"), "a rule derives it");
    assert!(
        commit.is_protected("edge"),
        "a fact gives facts like a rule"
    );

    let import = ImportDirective::new("edge", "csv", Vec::new());
    let mut pipeline = Pipeline::new(Program::new(vec![
        Statement::Directive(Directive::Import(import)),
        rule("reach", "edge"),
    ]));
    let commit = pipeline.commit("prune");
    assert!(commit.is_protected("reach"));
    assert!(
        !commit.is_protected("edge"),
        "only an import gives it facts"
    );

    let mut pipeline = Pipeline::new(Program::new(vec![
        fact("edge", 1),
        rule("step", "edge"),
        rule("reach", "step"),
        output("reach"),
    ]));
    let commit = pipeline.commit("prune");
    assert!(commit.is_protected("reach"), "it is declared");
    assert!(
        !commit.is_protected("step"),
        "another predicate is declared"
    );
}

/// The protected predicates are those of the written program.
/// A predicate whose rule an earlier transformation replaced by an import is still protected,
/// though no rule of the later transformation's input derives it.
#[test]
fn a_later_transformation_is_told_what_the_written_program_protects() {
    let (mut pipeline, written) = loaded();
    let reach = pipeline.revision_statements(written)[1];

    let mut first = pipeline.commit("precompute");
    let import = ImportDirective::new("reach", "csv", Vec::new());
    first.replace(reach, Statement::Directive(Directive::Import(import)));
    first.finish();

    let second = pipeline.commit("prune");
    assert!(second.is_protected("reach"));
}
