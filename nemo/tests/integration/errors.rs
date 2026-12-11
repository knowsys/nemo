//! The errors of a refused program: a method that sets the program or changes a setting returns
//! every error that it finds, and leaves the engine as it was.

use nemo::{codes, engine::Engine};
use nemo_physical::{
    diagnostics::{Code, Diagnostic, Severity},
    value::DataValue,
};

use crate::common::{count, extend, parse_into, rows};

/// Returns the code of each error, with the name of its source and its line.
fn places(errors: &[Diagnostic]) -> Vec<(Code, String, u32)> {
    errors
        .iter()
        .map(|error| {
            let location = error.location().expect("every error is located");
            let source = location.source.as_deref().unwrap_or_default();
            (error.code(), source.to_owned(), location.line)
        })
        .collect()
}

/// Returns an engine with the modules `lib::a` and `lib::b`, each with an unsafe rule on its
/// second line.
fn with_modules() -> Engine {
    let mut engine = Engine::new();
    for name in ["lib::a", "lib::b"] {
        engine
            .register_module(name, "@output q .\nq(?x) :- r(?y) .\nr(1) .\n")
            .expect("the name is a module name");
    }

    engine
}

/// Returns the errors with which the engine refuses the program in `source`.
fn refused(engine: &mut Engine, source: &str) -> Vec<Diagnostic> {
    let program = parse_into(engine, source);
    engine
        .set_program(program)
        .expect_err("the program has errors")
}

/// Two rules with unbound variables.
const TWO_UNSAFE_RULES: &str = "p(1) .\nq(?a) :- p(?y) .\nr(?b) :- p(?z) .\n@output q .\n";

/// Two `@use`s of modules that do not exist, and a rule with an unbound variable.
const TWO_MISSING_MODULES: &str = "@use missing::one {} as a .\n@use missing::two {} as b .\n\
                                   p(1) .\nq(?a) :- p(?y) .\n";

/// Two copies of `lib::a`, one of `lib::b`, and a rule with an unbound variable.
const MODULES_WITH_ERRORS: &str = "p(1) .\n@use lib::a {} as one .\n@use lib::a {} as two .\n\
                                   @use lib::b {} as three .\nz(?x) :- p(?y) .\n";

/// Each statement with an error adds its error, in the order of the statements.
#[test]
fn every_statement_with_an_error_returns_its_error() {
    let errors = refused(&mut Engine::new(), TWO_UNSAFE_RULES);
    assert_eq!(
        places(&errors),
        [
            (codes::UNSAFE_VARIABLE, String::from("test.rls"), 2),
            (codes::UNSAFE_VARIABLE, String::from("test.rls"), 3),
        ],
        "{errors:#?}"
    );
}

/// A `@use` that does not link hides neither another `@use` that does not link nor the
/// errors of the statements.
#[test]
fn a_use_that_does_not_link_hides_no_other_error() {
    let errors = refused(&mut Engine::new(), TWO_MISSING_MODULES);
    assert_eq!(
        places(&errors),
        [
            (codes::NO_SUCH_MODULE, String::from("test.rls"), 1),
            (codes::NO_SUCH_MODULE, String::from("test.rls"), 2),
            (codes::UNSAFE_VARIABLE, String::from("test.rls"), 4),
        ],
        "{errors:#?}"
    );
}

/// Returns an engine with the module `pass`, which offers its input, and the module `reads`,
/// which also offers what the rule on its fourth line derives from the input.
fn with_modules_that_offer_their_input() -> Engine {
    let mut engine = Engine::new();
    for (name, text) in [
        ("pass", "@input inp .\n@output inp .\n"),
        (
            "reads",
            "@input inp .\n@output inp .\n@output out .\nout(?x) :- inp(?x) .\n",
        ),
    ] {
        engine
            .register_module(name, text)
            .expect("the name is a module name");
    }

    engine
}

/// Inputs bound in a cycle are the error of each `@use` whose binding is part of the cycle.
/// A `@use` whose binding leads into the cycle and a rule that reads one of the names add none.
#[test]
fn a_binding_cycle_is_the_error_of_its_uses_only() {
    let errors = refused(
        &mut with_modules_that_offer_their_input(),
        "@use pass { inp: b::inp } as a .\n@use pass { inp: a::inp } as b .\n\
         @use pass { inp: a::inp } as c .\nq(?x) :- c::inp(?x), a::inp(?x) .\n",
    );
    assert_eq!(
        places(&errors),
        [
            (codes::PASSED_IN_CYCLE, String::from("test.rls"), 1),
            (codes::PASSED_IN_CYCLE, String::from("test.rls"), 2),
        ],
        "{errors:#?}"
    );
}

/// A rule that reads a name that a binding leaves unknown is checked like any other rule,
/// and so is the module's own rule over the input, which keeps what it derives known.
#[test]
fn a_rule_over_a_name_that_a_binding_leaves_unknown_is_checked() {
    let mut engine = with_modules_that_offer_their_input();
    let errors = refused(
        &mut engine,
        "@use reads { inp: a::inp } as a .\nq(?x) :- a::out(?x) .\n\
         r(?x, ?y) :- a::inp(?x) .\n",
    );
    assert_eq!(
        places(&errors),
        [
            (codes::PASSED_IN_CYCLE, String::from("test.rls"), 1),
            (codes::UNSAFE_VARIABLE, String::from("test.rls"), 3),
        ],
        "{errors:#?}"
    );
    assert!(engine.reports().is_empty(), "{:#?}", engine.reports());
}

/// An input bound to an unknown name is the error of that `@use` only:
/// neither the module's rule over the input, nor a `@use` or a rule that reads the name that
/// the module offers for it, adds one.
#[test]
fn a_binding_to_an_unknown_name_is_the_error_of_its_use_only() {
    let errors = refused(
        &mut with_modules_that_offer_their_input(),
        "@use reads { inp: zzz::foo } as a .\n@use pass { inp: a::inp } as c .\n\
         q(?x) :- a::out(?x), c::inp(?x) .\n",
    );
    assert_eq!(
        places(&errors),
        [(codes::UNKNOWN_MODULE, String::from("test.rls"), 1)],
        "{errors:#?}"
    );
}

/// A rule that reads an input bound to a name of a `@use` that does not link adds no error.
#[test]
fn a_binding_to_a_use_that_does_not_link_adds_no_error() {
    let errors = refused(
        &mut with_modules_that_offer_their_input(),
        "d(1) .\n@use missing { x: d } as u .\n@use pass { inp: u::foo } as a .\n\
         q(?x) :- a::inp(?x) .\n",
    );
    assert_eq!(
        places(&errors),
        [(codes::NO_SUCH_MODULE, String::from("test.rls"), 2)],
        "{errors:#?}"
    );
}

/// The errors of every module that the program uses are returned with those of the program,
/// each once, however often the module is used, and in the module's text.
#[test]
fn the_error_of_each_module_is_returned_once() {
    let errors = refused(&mut with_modules(), MODULES_WITH_ERRORS);
    assert_eq!(
        places(&errors),
        [
            (codes::UNSAFE_VARIABLE, String::from("test.rls"), 5),
            (codes::UNSAFE_VARIABLE, String::from("lib/a.rls"), 2),
            (codes::UNSAFE_VARIABLE, String::from("lib/b.rls"), 2),
        ],
        "{errors:#?}"
    );
}

/// Setting a program returns the errors that a check of the program reports, in the same order.
#[test]
fn setting_a_program_returns_the_errors_of_its_check() {
    for source in [TWO_UNSAFE_RULES, TWO_MISSING_MODULES, MODULES_WITH_ERRORS] {
        let mut engine = with_modules();
        let program = parse_into(&mut engine, source);
        let checked: Vec<Diagnostic> = engine
            .check_program(program.clone())
            .diagnostics()
            .iter()
            .filter(|diagnostic| diagnostic.severity() == Severity::Error)
            .cloned()
            .collect();

        let mut engine = with_modules();
        let errors = refused(&mut engine, source);
        assert_eq!(errors, checked, "{source}");
    }
}

/// A parameter value that two statements refuse returns both errors, and the engine keeps the
/// value that it had.
#[test]
fn a_refused_value_returns_every_error_and_keeps_the_old_value() {
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        "@declare a(int) .\n@declare b(int) .\n@parameter $v = 1 .\na($v) .\nb($v) .\n",
    );
    engine.set_program(program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    let errors = engine
        .set_parameter("v", "one")
        .expect_err("`a` and `b` hold integers");
    assert_eq!(
        places(&errors),
        [
            (codes::FACT_OUTSIDE_DECLARATION, String::from("test.rls"), 4),
            (codes::FACT_OUTSIDE_DECLARATION, String::from("test.rls"), 5),
        ],
        "{errors:#?}"
    );

    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "a"), ["1"]);
    assert_eq!(rows(&mut engine, "b"), ["1"]);
}

/// A program with a warning and an error: a rule compares a name with an age,
/// and a rule has an unbound variable.
const WARNED_AND_REFUSED: &str = "@declare person(name: string, age: int) .\n\
                                  person(\"Ann\", 34) .\n\
                                  confused(?x) :- person(?x, ?a), ?x > ?a .\n\
                                  unbound(?x, ?z) :- person(?x, ?a) .\n";

/// The errors of a refused program are returned and not kept among the reports.
/// The warnings of a refused first program stay among them,
/// and a refused program that would replace another leaves the reports as they were.
#[test]
fn a_refused_program_leaves_its_errors_out_of_the_reports() {
    let mut engine = Engine::new();
    let errors = refused(&mut engine, WARNED_AND_REFUSED);
    let reported: Vec<Code> = engine.reports().iter().map(Diagnostic::code).collect();
    assert_eq!(reported, [codes::NEVER_FIRES], "{errors:#?}");
    assert_eq!(
        errors.iter().map(Diagnostic::code).collect::<Vec<_>>(),
        [codes::UNSAFE_VARIABLE]
    );

    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        "@declare person(name: string, age: int) .\nperson(\"Bo\", 17) .\n\
         person(\"Cy\", 20) .\nconfused(?x) :- person(?x, ?a), ?x > ?a .\n",
    );
    engine.set_program(program).expect("the program is set");
    let before = engine.reports().to_vec();
    assert_eq!(
        places(&before),
        [(codes::NEVER_FIRES, String::from("test.rls"), 4)]
    );
    refused(&mut engine, WARNED_AND_REFUSED);
    assert_eq!(engine.reports(), before.as_slice());
}

/// Returns the code of each error, with the predicate that it names.
fn predicates(errors: &[Diagnostic]) -> Vec<(Code, Option<&str>)> {
    errors
        .iter()
        .map(|error| {
            let predicate = error.field("name").or_else(|| error.field("predicate"));
            (error.code(), predicate)
        })
        .collect()
}

/// Gives the engine a row of one string for each of the predicates `p` and `q`.
fn give_strings(engine: &mut Engine) {
    for (predicate, value) in [("p", "a"), ("q", "b")] {
        engine
            .add_rows(predicate, [vec![DataValue::string(value)]])
            .expect("the engine takes the row");
    }
}

/// Each block of rows given before the program to a predicate that is no input of the program
/// returns its error, and the rows wait for the next program.
#[test]
fn every_waiting_block_of_a_predicate_without_input_returns_its_error() {
    let mut engine = Engine::new();
    give_strings(&mut engine);
    let errors = refused(&mut engine, "r(1) .\n");
    assert_eq!(
        predicates(&errors),
        [
            (codes::FACTS_WITHOUT_INPUT, Some("p")),
            (codes::FACTS_WITHOUT_INPUT, Some("q")),
        ],
        "{errors:#?}"
    );

    let program = parse_into(&mut engine, "@input p .\n@input q .\n");
    engine
        .set_program(program)
        .expect("the program takes the rows");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!((count(&mut engine, "p"), count(&mut engine, "q")), (1, 1));
}

/// Each block of rows given before the program with a value that the program refuses returns
/// its error, and the rows wait for the next program.
#[test]
fn every_waiting_block_with_a_refused_value_returns_its_error() {
    let mut engine = Engine::new();
    give_strings(&mut engine);
    let errors = refused(
        &mut engine,
        "@input p .\n@input q .\n@declare p(int) .\n@declare q(int) .\n",
    );
    assert_eq!(
        predicates(&errors),
        [
            (codes::FACT_OUTSIDE_DECLARATION, Some("p")),
            (codes::FACT_OUTSIDE_DECLARATION, Some("q")),
        ],
        "{errors:#?}"
    );

    let program = parse_into(&mut engine, "@input p .\n@input q .\n");
    engine
        .set_program(program)
        .expect("the program takes the rows");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!((count(&mut engine, "p"), count(&mut engine, "q")), (1, 1));
}

/// New declarations that refuse the stored rows of two predicates return an error each,
/// and the engine keeps the program that it had.
#[test]
fn every_declaration_that_stored_rows_contradict_returns_its_error() {
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        "@input p .\n@input q .\nr(?x) :- p(?x) .\nr(?x) :- q(?x) .\n",
    );
    engine.set_program(program).expect("the program is set");
    give_strings(&mut engine);
    engine.reason().expect("reasoning reaches the fixpoint");

    let errors = extend(&mut engine, "@declare p(int) .\n@declare q(int) .\n")
        .expect_err("`p` and `q` hold strings");
    assert_eq!(
        predicates(&errors),
        [
            (codes::FACT_OUTSIDE_DECLARATION, Some("p")),
            (codes::FACT_OUTSIDE_DECLARATION, Some("q")),
        ],
        "{errors:#?}"
    );

    engine
        .add_rows("p", [vec![DataValue::string("c")]])
        .expect("`p` takes strings");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "r"), 3);
}

/// A program that replaces the engine's returns an error for the given rows of a predicate that
/// is no input of it, and one for the given rows of a predicate whose declaration refuses them.
#[test]
fn a_replacement_returns_the_errors_of_every_block_of_rows() {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, "@input p .\n@input q .\n");
    engine.set_program(program).expect("the program is set");
    give_strings(&mut engine);

    let program = parse_into(&mut engine, "@input p .\n@declare p(int) .\n");
    let errors = engine
        .set_program(program)
        .expect_err("`q` is no input, and `p` holds a string");
    assert_eq!(
        predicates(&errors),
        [
            (codes::FACTS_WITHOUT_INPUT, Some("q")),
            (codes::FACT_OUTSIDE_DECLARATION, Some("p")),
        ],
        "{errors:#?}"
    );
}
