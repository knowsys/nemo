//! Tests of the pipeline: loading, commits, stage lists, fresh names, and the reports.

use nemo_physical::diagnostics::Code;

use super::*;

use crate::model::{
    Atom, Attribute, Directive, Fact, FileId, Identifier, ImportDirective, Literal, ModuleName,
    OutputDirective, Rule, Span, Term, UseDirective, Variable,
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

/// Returns a pipeline loaded with three statements, and the loaded revision.
fn loaded() -> (Pipeline, RevisionId) {
    let mut pipeline = Pipeline::new();
    let revision = pipeline.load(Program::new(vec![
        fact("edge", 1),
        rule("reach", "edge"),
        fact("edge", 2),
    ]));

    (pipeline, revision)
}

/// A loaded program is returned unchanged.
#[test]
fn loading_round_trips_the_program() {
    let (pipeline, revision) = loaded();
    assert_eq!(
        pipeline.program(revision).to_string(),
        "edge(1) .\nreach(?x) :- edge(?x) .\nedge(2) ."
    );
}

/// A rewind removes the statements, edges and revisions added since the mark,
/// and keeps what was there before.
#[test]
fn rewinding_removes_what_was_added_since_the_mark() {
    let (mut pipeline, revision) = loaded();
    let ids = pipeline.revision_statements(revision).to_vec();
    let mark = pipeline.mark();

    let mut commit = pipeline.commit(revision, "rewrite");
    commit.replace(ids[1], rule("reach", "link"));
    commit.finish();
    pipeline.load(Program::new(vec![fact("other", 1)]));
    assert_ne!(pipeline.mark(), mark);

    pipeline.rewind(mark);
    assert_eq!(pipeline.mark(), mark);
    assert_eq!(pipeline.revision_statements(revision), ids);

    // The ids given out after a rewind start where the removed ones did.
    let again = pipeline.load(Program::new(vec![fact("other", 2)]));
    assert_eq!(pipeline.program(again).to_string(), "other(2) .");
}

/// Forgetting what came before a mark removes it, and what was added since keeps its ids.
#[test]
fn forgetting_keeps_the_ids_of_what_was_added_since_the_mark() {
    let (mut pipeline, _) = loaded();
    let mark = pipeline.mark();

    let later = pipeline.load(Program::new(vec![fact("other", 1), rule("reach", "other")]));
    let ids = pipeline.revision_statements(later).to_vec();
    let mut commit = pipeline.commit(later, "rewrite");
    let new = commit.replace(ids[1], rule("reach", "link"));
    let after = commit.finish();

    pipeline.forget_before(mark);
    assert_eq!(pipeline.revision_statements(later), ids);
    assert_eq!(
        pipeline.program(later).to_string(),
        "other(1) .\nreach(?x) :- other(?x) ."
    );
    assert_eq!(
        pipeline.program(after).to_string(),
        "other(1) .\nreach(?x) :- link(?x) ."
    );
    assert_eq!(
        pipeline.statement(new).to_string(),
        "reach(?x) :- link(?x) ."
    );
    assert!(pipeline.ran(after, "rewrite"));

    // What is added next gets new ids, and a rewind still removes it.
    let mark = pipeline.mark();
    let next = pipeline.load(Program::new(vec![fact("more", 3)]));
    assert_eq!(pipeline.program(next).to_string(), "more(3) .");
    pipeline.rewind(mark);
    assert_eq!(pipeline.mark(), mark);
    assert_eq!(
        pipeline.program(after).to_string(),
        "other(1) .\nreach(?x) :- link(?x) ."
    );
}

/// A commit without changes keeps every statement, and its revision counts as run by its stage.
#[test]
fn keeping_is_the_default() {
    let (mut pipeline, revision) = loaded();
    let before = pipeline.revision_statements(revision).to_vec();
    let commit = pipeline.commit(revision, "noop");
    let after = commit.finish();
    assert_eq!(pipeline.revision_statements(after), before);
    assert!(pipeline.ran(after, "noop"));
}

/// A replacement takes the place of the statement it replaces, which stays in the arena.
#[test]
fn replacing_preserves_position() {
    let (mut pipeline, revision) = loaded();
    let ids = pipeline.revision_statements(revision).to_vec();

    let mut commit = pipeline.commit(revision, "rewrite");
    let new = commit.replace(ids[1], rule("reach", "link"));
    let after = commit.finish();

    let live = pipeline.revision_statements(after).to_vec();
    assert_eq!(live, vec![ids[0], new, ids[2]]);

    // The old version stays in the arena.
    assert_eq!(
        pipeline.statement(ids[1]).to_string(),
        "reach(?x) :- edge(?x) ."
    );
}

/// A new statement without a span gets the span of the statement whose place it takes,
/// and keeps a span of its own.
#[test]
fn a_new_statement_takes_the_span_of_its_place() {
    let mut pipeline = Pipeline::new();
    let file = pipeline.add_source("program.rls", "");
    let span = Span {
        file,
        start: 10,
        end: 30,
    };
    let mut spanned = rule("reach", "edge");
    spanned.set_span(Some(span));
    let revision = pipeline.load(Program::new(vec![spanned]));
    let ids = pipeline.revision_statements(revision).to_vec();

    let mut commit = pipeline.commit(revision, "normalize");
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

    let mut commit = pipeline.commit(revision, "normalize");
    let step = commit.add(rule("step", "edge"), ids[1]);
    commit.remove(ids[2]);
    let last = commit.add(fact("edge", 3), ids[2]);
    let after = commit.finish();

    let live = pipeline.revision_statements(after).to_vec();
    assert_eq!(live, vec![ids[0], step, ids[1], last]);

    // The removed version stays in the arena.
    assert_eq!(pipeline.statement(ids[2]).to_string(), "edge(2) .");
}

/// A stage that replaces every rule by `reach(?x) :- name(?x) .`, where `name` is the stage's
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

/// Applying a stage list skips the stages that a revision has been through.
#[test]
fn applying_skips_stages_already_run() {
    let (mut pipeline, revision) = loaded();
    let mut stages = Stages::new();
    stages.push(RenameBodies("alpha"));
    stages.push(RenameBodies("beta"));

    let first = pipeline.apply(&stages, revision);
    assert!(pipeline.ran(first, "alpha") && pipeline.ran(first, "beta"));

    // Applying the same list again changes nothing.
    let second = pipeline.apply(&stages, first);
    assert_eq!(second, first);

    // A longer list applies only the new stage.
    stages.push(RenameBodies("gamma"));
    let third = pipeline.apply(&stages, first);
    assert_ne!(third, first);
    assert_eq!(
        pipeline.program(third).to_string(),
        "edge(1) .\nreach(?x) :- gamma(?x) .\nedge(2) ."
    );
}

/// A stage is inserted directly before or after the named stage.
#[test]
fn stage_lists_support_insertion() {
    let mut stages = Stages::new();
    stages.push(RenameBodies("normalize"));
    stages.push(RenameBodies("validate"));
    stages.insert_before("validate", RenameBodies("custom"));
    stages.insert_after("normalize", RenameBodies("early"));
    assert_eq!(
        stages.names(),
        vec!["normalize", "early", "custom", "validate"]
    );
}

/// Inserting a stage beside a name that no stage has panics.
#[test]
#[should_panic(expected = "there is no stage named `missing`")]
fn inserting_beside_an_unknown_stage_panics() {
    let mut stages = Stages::new();
    stages.push(RenameBodies("normalize"));
    stages.insert_before("missing", RenameBodies("x"));
}

/// A stage that requires other stages and rewrites through a function.
struct RequiringStage {
    /// The stage's name.
    name: &'static str,
    /// The stages it requires.
    requires: &'static [&'static str],
    /// The rewrite.
    rewrite: fn(&mut Commit<'_>),
}

impl Transformation for RequiringStage {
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

/// A stage that rewrites nothing and requires the given stages.
fn idle(name: &'static str, requires: &'static [&'static str]) -> RequiringStage {
    RequiringStage {
        name,
        requires,
        rewrite: |_| {},
    }
}

/// A stage listed before a stage that it requires panics.
#[test]
#[should_panic(expected = "the `late` stage requires the `early` stage before it")]
fn a_stage_before_what_it_requires_panics() {
    let (mut pipeline, revision) = loaded();
    let mut stages = Stages::new();
    stages.push(idle("late", &["early"]));
    stages.push(idle("early", &[]));
    let _ = pipeline.apply(&stages, revision);
}

/// A stage listed after the stages that it requires runs.
#[test]
fn a_stage_after_what_it_requires_runs() {
    let (mut pipeline, revision) = loaded();
    let mut stages = Stages::new();
    stages.push(idle("early", &[]));
    stages.push(idle("late", &["early"]));
    let after = pipeline.apply(&stages, revision);
    assert!(pipeline.ran(after, "late"));
}

/// A module instance knows the chain of `@use` directives that made it,
/// and has the name and text of its file.
#[test]
fn an_instance_knows_the_uses_that_made_it() {
    let mut pipeline = Pipeline::new();
    let main = pipeline.add_source("main.rls", "@use a as one .");
    let module = pipeline.add_source("a.rls", "@use b as two .");
    let inner = pipeline.add_source("b.rls", "p(1) .");
    let using = |alias: &str, file: FileId| UseDirective {
        module: ModuleName {
            parents: 0,
            segments: vec![alias.to_owned()],
        },
        bindings: Vec::new(),
        values: Vec::new(),
        alias: alias.to_owned(),
        span: Some(Span {
            file,
            start: 0,
            end: 1,
        }),
    };
    let one = pipeline.add_instance(module, using("one", main));
    let two = pipeline.add_instance(inner, using("two", one));
    let aliases: Vec<&str> = pipeline
        .instances(two)
        .iter()
        .map(|directive| directive.alias.as_str())
        .collect();
    assert_eq!(aliases, ["one", "two"]);
    assert_eq!(pipeline.file_name(two), Some("b.rls"));
    assert_eq!(pipeline.text(two), Some("p(1) ."));

    // The file itself is not an instance.
    assert!(pipeline.instances(inner).is_empty());
}

/// A sweep drops the transient sources that nothing points into.
/// It keeps those that a statement or a report points into, with the files of the `@use`
/// directives around an instance, and every source that is not transient.
#[test]
fn a_sweep_drops_the_transient_sources_that_nothing_points_into() {
    let span = |file: FileId| Span {
        file,
        start: 0,
        end: 1,
    };
    let using = |file: FileId| UseDirective {
        module: ModuleName {
            parents: 0,
            segments: vec!["a".to_owned()],
        },
        bindings: Vec::new(),
        values: Vec::new(),
        alias: "one".to_owned(),
        span: Some(span(file)),
    };

    let mut pipeline = Pipeline::new();
    let kept = pipeline.add_source("kept.rls", "p(1) .");
    let main = pipeline.add_transient_source("main.rls", "@use a as one .");
    let module = pipeline.add_transient_source("a.rls", "p(1) .");
    let instance = pipeline.add_instance(module, using(main));
    let reported = pipeline.add_transient_source("reported.rls", "p(1) .");
    let unused = pipeline.add_transient_source("unused.rls", "p(1) .");

    let mut statement = fact("p", 1);
    statement.set_span(Some(span(instance)));
    pipeline.load(Program::new(vec![statement]));
    pipeline
        .report(Diagnostic::warning(Code::new(1), "a warning").with_label(span(reported), "here"));

    pipeline.sweep_sources();
    let registered: Vec<FileId> = pipeline.sources().map(|source| source.file).collect();
    assert_eq!(registered, [kept, main, instance, reported]);
    assert_eq!(pipeline.text(module), None);
    assert_eq!(pipeline.text(unused), None);

    // The instance has its text still, and the id of a dropped source is not given again.
    assert_eq!(pipeline.text(instance), Some("p(1) ."));
    let next = pipeline.add_source("next.rls", "p(2) .");
    assert!(next.index() > unused.index());
}

/// A fresh name is its stem and a hash of what the predicate stands for,
/// so it is the same in every program, whatever else a stage names.
#[test]
fn fresh_names_follow_what_the_predicate_stands_for() {
    let mut pipeline = Pipeline::new();
    let revision = pipeline.load(Program::new(vec![rule("reach", "edge")]));
    let mut commit = pipeline.commit(revision, "fold");
    assert_eq!(commit.fresh("part", "b"), Identifier::bare("part_29622ee9"));
    assert_eq!(commit.fresh("part", "a"), Identifier::bare("part_296230c0"));

    let revision = pipeline.load(Program::new(vec![rule("reach", "edge")]));
    let mut commit = pipeline.commit(revision, "fold");
    assert_eq!(commit.fresh("part", "a"), Identifier::bare("part_296230c0"));
}

/// Fresh names skip the names in use, and a name once returned counts as used.
#[test]
fn fresh_names_avoid_every_name_in_use() {
    let mut pipeline = Pipeline::new();
    let revision = pipeline.load(Program::new(vec![
        fact("part_296230c0", 1),
        rule("reach", "part_296230c0_2"),
    ]));
    let mut commit = pipeline.commit(revision, "fold");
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

/// A reported diagnostic is kept among the pipeline's reports.
#[test]
fn reports_accumulate_in_one_sink() {
    let (mut pipeline, _) = loaded();
    pipeline.report(Diagnostic::warning(Code::new(999), "something noteworthy"));
    assert_eq!(pipeline.reports().len(), 1);
}

/// The line and column of every position, including those past the end of the text,
/// agree with a scan of the text, also in a module instance.
#[test]
fn line_columns_agree_with_a_scan_of_the_text() {
    let mut pipeline = Pipeline::new();
    let text = "p(1) .\n\nq(\"äö\") . r(2) .\r\n  s(3) .";
    let file = pipeline.add_source("program.rls", text);
    let instance = pipeline.add_instance(
        file,
        UseDirective {
            module: ModuleName {
                parents: 0,
                segments: vec!["one".to_owned()],
            },
            bindings: Vec::new(),
            values: Vec::new(),
            alias: "one".to_owned(),
            span: None,
        },
    );
    let length = u32::try_from(text.len()).expect("the text is short");
    for start in 0..=length + 2 {
        let span = Span {
            file,
            start,
            end: start,
        };
        let scanned = Some(span.line_column(text));
        assert_eq!(pipeline.line_column(span), scanned, "at byte {start}");
        assert_eq!(
            pipeline.line_column(Span {
                file: instance,
                ..span
            }),
            scanned,
            "an instance shares the text's lines"
        );
    }
}

/// A diagnostic about a statement built in code quotes the statement, on one line.
/// A diagnostic that has a label stays as it is,
/// and so does one about a statement that was read from a text.
#[test]
fn a_diagnostic_about_a_statement_built_in_code_quotes_it() {
    let mut pipeline = Pipeline::new();
    let file = pipeline.add_source("program.rls", "edge(1) .");
    let (parsed, problems) = Program::parse_with_file("edge(1) .", file);
    assert!(problems.is_empty(), "{problems:?}");
    let read = parsed.statements[0].clone();
    let place = read.span().expect("the parser sets the span");

    let Statement::Rule(mut named) = rule("reach", "edge") else {
        unreachable!("the helper returns a rule");
    };
    named.attributes.push(Attribute {
        name: Identifier::bare("name"),
        arguments: vec![Term::string("r")],
        span: None,
    });
    let revision = pipeline.load(Program::new(vec![read, Statement::Rule(named)]));
    let ids = pipeline.revision_statements(revision).to_vec();
    let problem = || Diagnostic::error(Code::new(1), "refused");

    let quoted = pipeline.quote_built_statement(problem(), ids[1]);
    assert_eq!(
        quoted.notes(),
        ["in `#[name(\"r\")] reach(?x) :- edge(?x) .`"]
    );

    let labelled = problem().with_label(place, "here");
    assert_eq!(
        pipeline.quote_built_statement(labelled.clone(), ids[1]),
        labelled
    );
    assert_eq!(pipeline.quote_built_statement(problem(), ids[0]), problem());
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
    let (mut pipeline, revision) = loaded();
    let commit = pipeline.commit(revision, "prune");
    assert!(commit.is_protected("reach"), "a rule derives it");
    assert!(
        commit.is_protected("edge"),
        "a fact gives facts like a rule"
    );

    let mut pipeline = Pipeline::new();
    let import = ImportDirective::new("edge", "csv", Vec::new());
    let revision = pipeline.load(Program::new(vec![
        Statement::Directive(Directive::Import(import)),
        rule("reach", "edge"),
    ]));
    let commit = pipeline.commit(revision, "prune");
    assert!(commit.is_protected("reach"));
    assert!(
        !commit.is_protected("edge"),
        "only an import gives it facts"
    );

    let mut pipeline = Pipeline::new();
    let revision = pipeline.load(Program::new(vec![
        fact("edge", 1),
        rule("step", "edge"),
        rule("reach", "step"),
        output("reach"),
    ]));
    let commit = pipeline.commit(revision, "prune");
    assert!(commit.is_protected("reach"), "it is declared");
    assert!(
        !commit.is_protected("step"),
        "another predicate is declared"
    );
}

/// The protected predicates are those of the written program.
/// A predicate whose rule an earlier stage replaced by an import is still protected,
/// though no rule of the later stage's input derives it.
#[test]
fn a_later_stage_is_told_what_the_written_program_protects() {
    let (mut pipeline, written) = loaded();
    let reach = pipeline.revision_statements(written)[1];

    let mut first = pipeline.commit(written, "precompute");
    let import = ImportDirective::new("reach", "csv", Vec::new());
    first.replace(reach, Statement::Directive(Directive::Import(import)));
    let precomputed = first.finish();

    let second = pipeline.commit(precomputed, "prune");
    assert!(second.is_protected("reach"));
}
