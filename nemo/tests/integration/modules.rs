//! Modules and the programs that use them: a module is checked on its own, against the names
//! and types that it declares for its inputs and parameters, and each `@use` is checked for
//! whether the predicates it binds fit those inputs.
//! The `@module` blocks of a program are linked as the engine is given them,
//! also in a program made of several texts, and in one whose text is not registered.

use nemo::{
    codes,
    engine::Engine,
    model::{Program, Statement},
};
use nemo_physical::diagnostics::{Diagnostic, Location, Severity};

use crate::common::{extend_text, one_error, rows};

/// Returns an engine with the given module texts registered under their names.
fn engine_with(modules: &[(&str, &str)]) -> Engine {
    let mut engine = Engine::new();
    for (name, text) in modules {
        engine
            .register_module(name, *text)
            .expect("the name is a module name");
    }

    engine
}

/// Returns the problem that loading `main.rls` with the given text fails with, and panics
/// unless it is the only one.
fn refusal(modules: &[(&str, &str)], main: &str) -> Diagnostic {
    let refused = engine_with(modules)
        .set_program_text("main.rls", main)
        .expect_err("the program is refused");
    let [problem] = refused.as_slice() else {
        panic!("the program has one problem: {refused:?}");
    };

    problem.clone()
}

/// Returns an engine that loaded `main.rls` with the given text and reasoned.
fn loaded(modules: &[(&str, &str)], main: &str) -> Engine {
    let mut engine = engine_with(modules);
    engine
        .set_program_text("main.rls", main)
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
}

/// Returns the location at a line and column of the source with the given name.
fn at(source: &str, line: u32, column: u32) -> Location {
    Location {
        source: Some(source.into()),
        line,
        column,
    }
}

/// A module whose input holds integers.
const INTEGERS: (&str, &str) = (
    "lib::integers",
    "@input e(int) .\n@output r .\nr(?x) :- e(?x) .\n",
);

/// A module that mixes the two type names that it defines, which is an error of the module.
const UNITS: (&str, &str) = (
    "lib::units",
    "@type meters = int .\n\
     @type seconds = int .\n\
     @input dist(meters) .\n\
     @declare time(seconds) .\n\
     time(5) .\n\
     bad(?d) :- dist(?d), time(?d) .\n\
     @output bad .\n",
);

/// A predicate whose values do not fit the input it is bound to is refused at the `@use`.
#[test]
fn a_binding_whose_values_do_not_fit_the_input_is_refused_at_the_use() {
    let problem = refusal(
        &[INTEGERS],
        "l(1) .\nl(\"a\") .\n@use lib::integers { e: l } as a .\n",
    );

    assert_eq!(problem.code(), codes::BINDING_OUTSIDE_INPUT, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 3, 1)));
}

/// A predicate with another number of arguments than the input it is bound to is refused at
/// the `@use`.
#[test]
fn a_binding_of_another_arity_is_refused_at_the_use() {
    let module = (
        "lib::pairs",
        "@input e(int, int) .\n@output r .\nr(?x) :- e(?x, _) .\n",
    );
    let problem = refusal(&[module], "l(1) .\n@use lib::pairs { e: l } as a .\n");

    assert_eq!(problem.code(), codes::BINDING_ARITY, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 2, 1)));
}

/// A predicate without declared types may hold any value, so it does not fit a typed input.
#[test]
fn an_input_of_the_program_does_not_fit_a_typed_input() {
    let problem = refusal(
        &[INTEGERS],
        "@input l .\n@use lib::integers { e: l } as a .\n",
    );

    assert_eq!(problem.code(), codes::BINDING_OUTSIDE_INPUT, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 2, 1)));
}

/// A type name of the using program does not fit a type name of the module,
/// even with the same definition.
#[test]
fn a_type_name_of_the_program_does_not_fit_one_of_the_module() {
    let module = (
        "lib::distances",
        "@type meters = int .\n@input dist(meters) .\n@output long .\n\
         long(?d) :- dist(?d), ?d > 100 .\n",
    );
    let problem = refusal(
        &[module],
        "@type meters = int .\n@declare l(meters) .\nl(5) .\n\
         @use lib::distances { dist: l } as a .\n",
    );

    assert_eq!(problem.code(), codes::BINDING_OUTSIDE_INPUT, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 4, 1)));
}

/// A module's own type error is reported in the module's text, whatever the predicates bound
/// to its inputs hold.
#[test]
fn a_modules_own_type_error_is_located_in_the_module() {
    let problem = refusal(
        &[UNITS],
        "l(5) .\n@use lib::units { dist: l } as a .\n@use lib::units { dist: l } as b .\n",
    );

    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("lib/units.rls", 6, 1)));
}

/// A check reports a module's own error once, however often the program uses the module,
/// and only in the module's text.
#[test]
fn a_check_reports_a_modules_error_once_in_the_module() {
    let mut engine = engine_with(&[UNITS]);
    let report = engine.check_program_text(
        "main.rls",
        "l(5) .\n@use lib::units { dist: l } as a .\n@use lib::units { dist: l } as b .\n",
    );
    let clashes: Vec<&Diagnostic> = report
        .diagnostics()
        .iter()
        .filter(|diagnostic| diagnostic.code() == codes::TYPE_NAME_CLASH)
        .collect();
    let [clash] = clashes.as_slice() else {
        panic!("the error is reported once: {:?}", report.diagnostics());
    };

    assert_eq!(clash.location(), Some(&at("lib/units.rls", 6, 1)));
    assert!(
        clash.labels().iter().all(|label| {
            label
                .location
                .as_ref()
                .is_some_and(|location| location.source.as_deref() == Some("lib/units.rls"))
        }),
        "{clash:?}"
    );
}

/// A module whose input has no declared types is checked for any value in it.
#[test]
fn an_input_without_declared_types_may_hold_any_value() {
    let module = (
        "lib::untyped",
        "@input e .\n@declare r(int) .\n@output r .\nr(?x) :- e(?x) .\n",
    );
    let problem = refusal(&[module], "l(1) .\n@use lib::untyped { e: l } as a .\n");

    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("lib/untyped.rls", 4, 1)));
}

/// A module is checked for every value of a parameter's declared type,
/// since a `@use` gives the value.
#[test]
fn a_parameter_is_checked_for_every_value_of_its_type() {
    let module = (
        "lib::below",
        "@parameter $limit: int .\n@input e(int) .\n@output r .\n\
         r(?x) :- e(?x), ?x < $limit .\n",
    );
    let mut engine = loaded(
        &[module],
        "l(1) .\nl(5) .\n@use lib::below { e: l, $limit: 3 } as a .\nout(?x) :- a::r(?x) .\n",
    );

    assert_eq!(rows(&mut engine, "out"), ["1"]);
}

/// A parameter's default is checked as any value of the parameter's type,
/// since a `@use` may give another one.
#[test]
fn a_parameter_with_a_default_is_checked_for_every_value_of_its_type() {
    let module = (
        "lib::defaulted",
        "@parameter $x: number = 3 .\n@declare r(int) .\n@output r .\nr($x) .\n",
    );
    let problem = refusal(&[module], "@use lib::defaulted {} as a .\n");

    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("lib/defaulted.rls", 4, 1)));
}

/// A module that binds its input to an input of a module that it uses passes the values on,
/// and a predicate that does not fit is refused at the `@use` of the outer module.
#[test]
fn a_module_passes_its_input_on() {
    let inner = (
        "lib::inner",
        "@input e(int) .\n@output r .\nr(?x) :- e(?x) .\n",
    );
    let outer = (
        "lib::outer",
        "@input x(int) .\n@use inner { e: x } as i .\n@output out .\nout(?y) :- i::r(?y) .\n",
    );

    let mut engine = loaded(
        &[inner, outer],
        "l(1) .\n@use lib::outer { x: l } as o .\nresult(?y) :- o::out(?y) .\n",
    );
    assert_eq!(rows(&mut engine, "result"), ["1"]);

    let problem = refusal(
        &[inner, outer],
        "l(\"a\") .\n@use lib::outer { x: l } as o .\nresult(?y) :- o::out(?y) .\n",
    );
    assert_eq!(problem.code(), codes::BINDING_OUTSIDE_INPUT, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 2, 1)));
}

/// An extension that gives a predicate bound to an input values of other types is refused,
/// as the program with these values would be.
#[test]
fn an_extension_cannot_give_a_bound_predicate_values_outside_its_input() {
    let mut engine = loaded(&[INTEGERS], "l(1) .\n@use lib::integers { e: l } as a .\n");
    let refused =
        extend_text(&mut engine, "more.rls", "l(\"a\") .\n").expect_err("`l` would hold a string");
    let [problem] = refused.as_slice() else {
        panic!("the extension has one problem: {refused:?}");
    };

    assert_eq!(problem.code(), codes::BINDING_OUTSIDE_INPUT, "{problem:?}");
    assert_eq!(problem.location(), Some(&at("main.rls", 2, 1)));
}

/// A check reports a binding of another arity at the `@use` only,
/// and not again at the atoms of the module's copy.
#[test]
fn a_check_reports_a_binding_of_another_arity_once() {
    let module = (
        "lib::pairs",
        "@input e(int, int) .\n@output r .\nr(?x) :- e(?x, _) .\n",
    );
    let mut engine = engine_with(&[module]);
    let report = engine.check_program_text("main.rls", "l(1) .\n@use lib::pairs { e: l } as a .\n");
    let errors: Vec<&Diagnostic> = report
        .diagnostics()
        .iter()
        .filter(|diagnostic| diagnostic.severity() == Severity::Error)
        .collect();
    let [error] = errors.as_slice() else {
        panic!("one error: {:?}", report.diagnostics());
    };

    assert_eq!(error.code(), codes::BINDING_ARITY, "{error:?}");
}

/// Registers the given texts under their names, parses each with its own source id,
/// and returns their statements joined into one program, in the given order.
fn joined(engine: &mut Engine, texts: &[(&str, &str)]) -> Program {
    let mut statements = Vec::new();
    for (name, text) in texts {
        let file = engine
            .register_source(*name, *text)
            .expect("the text is small");
        let (parsed, diagnostics) = engine.parse_source(file);
        assert!(diagnostics.is_empty(), "{name}: {diagnostics:?}");
        statements.extend(parsed.statements);
    }

    Program::new(statements)
}

/// A text that defines a block and uses it.
const BLOCK_USER: (&str, &str) = (
    "b.rls",
    "@module blk { @output p . p(1) . }\n\
     @use blk {} as b .\n\
     r(?x) :- b::p(?x) .\n\
     @output r .\n",
);

/// A block of a program made of several texts is linked, whichever text holds it.
#[test]
fn a_block_in_the_second_of_two_texts_is_linked() {
    let mut engine = Engine::new();
    let program = joined(&mut engine, &[("a.rls", "x(1) .\n"), BLOCK_USER]);
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(rows(&mut engine, "r"), ["1"]);
}

/// A block reads no `@base` of another text of the program, in either order of the texts.
#[test]
fn a_block_reads_no_base_of_another_text() {
    let base = ("base.rls", "@base <http://one/> .\nx(1) .\n");
    let user = (
        "user.rls",
        "@module blk { @output p . p(k) . }\n\
         @use blk {} as b .\n\
         <http://two/r>(?x) :- b::p(?x) .\n\
         @output <http://two/r> .\n",
    );

    for texts in [[base, user], [user, base]] {
        let mut engine = Engine::new();
        let program = joined(&mut engine, &texts);
        engine.set_program(program).expect("the program loads");
        engine.reason().expect("reasoning reaches the fixpoint");

        assert_eq!(rows(&mut engine, "http://two/r"), ["k"], "{texts:?}");
    }
}

/// A block reads no `@prefix` of another text of the program, in either order of the texts:
/// the prefix is undeclared in the block.
#[test]
fn a_block_reads_no_prefix_of_another_text() {
    let prefix = ("prefix.rls", "@prefix ex: <http://e/> .\nx(1) .\n");
    let user = (
        "user.rls",
        "@module blk { @output p . p(ex:v) . }\n\
         @use blk {} as b .\n\
         r(?x) :- b::p(?x) .\n\
         @output r .\n",
    );

    for texts in [[prefix, user], [user, prefix]] {
        let mut engine = Engine::new();
        let program = joined(&mut engine, &texts);
        let problem = one_error(
            engine
                .set_program(program)
                .expect_err("`ex:` is undeclared in the block"),
        );

        assert_eq!(
            problem.code(),
            codes::UNDECLARED_PREFIX,
            "{texts:?}: {problem:?}"
        );
        assert_eq!(
            problem.location(),
            Some(&at("user.rls", 1, 29)),
            "{texts:?}"
        );
    }
}

/// A block whose statements are replaced after parsing is linked as the engine is given it,
/// not as its text writes it.
#[test]
fn a_block_changed_after_parsing_is_linked_as_given() {
    let mut engine = Engine::new();
    let mut program = joined(&mut engine, &[BLOCK_USER]);
    let (replacement, _) = Program::parse("@output p . p(2) .");
    let Some(Statement::Module(block)) = program.statements.first_mut() else {
        panic!("the program begins with its block");
    };
    block.statements = replacement.statements;

    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(rows(&mut engine, "r"), ["2"]);
}

/// An error in a block is reported once, also if another block uses the block and the program
/// uses that one twice, whether or not the program's text is registered.
#[test]
fn an_error_in_a_block_used_through_another_block_is_reported_once() {
    let text = "@module inner { @output p . @declare p(int) . p(\"text\") . }\n\
                @module outer { @output q . @use inner {} as i . q(?x) :- i::p(?x) . }\n\
                @use outer {} as o .\n\
                @use outer {} as o2 .\n\
                r(?x) :- o::q(?x) .\n\
                r(?x) :- o2::q(?x) .\n\
                @output r .\n";
    let count = |program: Program, engine: &mut Engine| {
        engine
            .check_program(program)
            .diagnostics()
            .iter()
            .filter(|diagnostic| diagnostic.code() == codes::FACT_OUTSIDE_DECLARATION)
            .count()
    };

    let mut engine = Engine::new();
    let program = joined(&mut engine, &[("main.rls", text)]);
    assert_eq!(count(program, &mut engine), 1, "registered");

    let (program, _) = Program::parse(text);
    assert_eq!(count(program, &mut Engine::new()), 1, "not registered");
}
