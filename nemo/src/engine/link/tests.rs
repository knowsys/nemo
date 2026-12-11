//! Tests of linking: modules that compute over their inputs, compose, and keep their
//! names private.

use std::fs;

use super::{files::identity, *};

use nemo_physical::diagnostics::Severity;

use crate::{
    codes,
    engine::Engine,
    model::Program,
    testing::{TempDirectory, one_error},
};

mod blocks;

/// Sets and reasons over a program whose modules are given in memory,
/// under the names that their `@use`s write.
///
/// Panics if setting the program fails with more than one error.
fn run(program: &str, modules: &[(&str, &str)]) -> Result<Engine, Diagnostic> {
    let mut engine = load(program, modules)?;
    engine.reason()?;
    Ok(engine)
}

/// Sets a program whose modules are given in memory.
///
/// Panics if setting the program fails with more than one error.
fn load(program: &str, modules: &[(&str, &str)]) -> Result<Engine, Diagnostic> {
    set(program, modules).map_err(one_error)
}

/// Sets a program whose modules are given in memory, and returns the engine or the errors of
/// the program.
fn set(program: &str, modules: &[(&str, &str)]) -> Result<Engine, Vec<Diagnostic>> {
    let mut engine = Engine::new();
    for (name, text) in modules {
        engine
            .register_module(name, *text)
            .expect("the name is a module name");
    }

    let file = engine
        .register_source("main.rls", program)
        .expect("the text is small");
    let (parsed, diagnostics) = Program::parse_with_file(program, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(parsed)?;
    Ok(engine)
}

/// Sets and reasons over a program in an engine with registered module roots and texts.
///
/// Panics if setting the program fails with more than one error.
fn run_in(mut engine: Engine, program: &str) -> Result<Engine, Diagnostic> {
    let file = engine
        .register_source("main.rls", program)
        .expect("the text is small");
    let (parsed, diagnostics) = Program::parse_with_file(program, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(parsed).map_err(one_error)?;
    engine.reason()?;
    Ok(engine)
}

/// Links a program as the file `main.rls` in a directory.
fn link_in(directory: &Path, program: &str) -> Result<Program, Diagnostic> {
    let mut engine = Engine::new();
    let file = engine
        .register_source(directory.join("main.rls").to_string_lossy(), program)
        .expect("the text is small");
    let (parsed, diagnostics) = Program::parse_with_file(program, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.try_link(parsed).map(|linked| linked.program)
}

impl Engine {
    /// Links a program, and returns it linked, or the error that linking reported.
    ///
    /// Panics if linking reported more than one error.
    fn try_link(&mut self, program: Program) -> Result<Linked, Diagnostic> {
        let mark = self.reports.mark();
        let linked = self.link_program(program, &mut ModuleFiles::default());
        let errors = self.reports.take_errors_since(mark);
        if errors.is_empty() {
            Ok(linked)
        } else {
            Err(one_error(errors))
        }
    }
}

/// Creates a temporary directory holding the given files.
fn directory_with(files: &[(&str, &str)]) -> TempDirectory {
    let directory = TempDirectory::new();
    for (path, text) in files {
        let path = directory.path().join(path);
        fs::create_dir_all(path.parent().expect("a file lies in a directory"))
            .expect("the directory is created");
        fs::write(&path, text).expect("the file is written");
    }

    directory
}

/// Returns a module over one input that passes the input to the module `name`
/// and offers what that module derives.
fn forwarding(name: &str) -> String {
    format!(
        "@input edge .\n@output reach .\n@use {name} {{ edge: edge }} as c .\n\
         reach(?x, ?y) :- c::reach(?x, ?y) ."
    )
}

/// Returns the row count of a predicate, or 0 if it has no table.
fn count(engine: &Engine, predicate: &str) -> usize {
    match engine.predicate(predicate) {
        Some(_) => engine
            .row_count(predicate)
            .expect("the predicate has a table"),
        None => 0,
    }
}

/// A module with a name that it does not offer.
const SECRETIVE: &str = "
    @input edge .
    @output reach .
    secret(99, 99) .
    reach(?x, ?y) :- edge(?x, ?y) .
";

/// A transitive-closure module over one input.
const CLOSURE: &str = "
    @input edge .
    @output reach .
    reach(?x, ?y) :- edge(?x, ?y) .
    reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
";

/// A warning about a rule of a module used twice is reported for each instance,
/// labeled with the instance's alias.
#[test]
fn a_warning_in_a_module_used_twice_names_each_instance() {
    let engine = load(
        "
        word(\"a\") . value(1) .
        @use dead { w: word, v: value } as one .
        @use dead { w: word, v: value } as two .
        ",
        &[(
            "dead",
            "@input w . @input v . @output dead .
dead(?x) :- w(?x), v(?x) .",
        )],
    )
    .expect("the program loads");
    let instances: Vec<&str> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::NEVER_FIRES)
        .map(|report| {
            report
                .labels()
                .last()
                .expect("the warning is labeled")
                .message
                .as_str()
        })
        .collect();
    assert_eq!(
        instances,
        ["in module `one`", "in module `two`"],
        "{:?}",
        engine.reports()
    );
}

/// A reference to a name that a module does not offer fails.
#[test]
fn a_name_a_module_keeps_to_itself_cannot_be_reached() {
    let problem = run(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        answer(?x, ?y) :- t::hidden(?x, ?y) .
        ",
        &[(
            "tc",
            "
            @input edge .
            @output reach .
            hidden(?x, ?y) :- edge(?x, ?y) .
            reach(?x, ?y) :- hidden(?x, ?y) .
            ",
        )],
    )
    .expect_err("`hidden` is not offered");
    assert_eq!(problem.code(), codes::NOT_OFFERED, "{problem:?}");
    assert_eq!(problem.field("module"), Some("t"));
    assert_eq!(problem.field("name"), Some("hidden"));
}

/// A program that writes a module's renamed name as an IRI, to read or to write it,
/// fails as using an owned name, even for a name the module offers.
#[test]
fn a_private_name_cannot_be_reached_by_writing_it_either() {
    // Writing the renamed name as an IRI would otherwise read what
    // the module keeps to itself and, as a fact, write to it.
    let module = "
        @input edge .
        @output reach .
        secret(99, 99) .
        reach(?x, ?y) :- edge(?x, ?y) .
    ";
    let problem = load(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        spy(?x, ?y) :- <t::secret>(?x, ?y) .
        ",
        &[("tc", module)],
    )
    .expect_err("`t::secret` is the module's name");
    assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
    assert_eq!(problem.field("alias"), Some("t"));

    let injected = load(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        <t::reach>(7, 7) .
        ",
        &[("tc", module)],
    )
    .expect_err("even a public name is the instantiation's to write");
    assert_eq!(injected.code(), codes::OWNED_NAME, "{injected:?}");
    assert_eq!(injected.field("alias"), Some("t"));
}

/// A name that a prefix expands into a module's namespace fails as an owned name,
/// whatever the prefix is called.
#[test]
fn a_prefix_cannot_form_a_module_name_either() {
    // The check is on what a name *resolves* to: a prefix whose
    // expansion is the instance's is the same name written shorter.
    let problem = load(
        "
        @prefix t: <t::> .
        link(1, 2) .
        @use tc { edge: link } as t .
        spy(?x, ?y) :- t:secret(?x, ?y) .
        ",
        &[("tc", SECRETIVE)],
    )
    .expect_err("`t:secret` resolves to the module's name");
    assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
    assert_eq!(problem.field("alias"), Some("t"));

    // Nor does the prefix have to be named after the alias.
    let renamed = load(
        "
        @prefix zz: <t::> .
        link(1, 2) .
        @use tc { edge: link } as t .
        spy(?x, ?y) :- zz:secret(?x, ?y) .
        ",
        &[("tc", SECRETIVE)],
    )
    .expect_err("what it is called changes nothing");
    assert_eq!(renamed.code(), codes::OWNED_NAME, "{renamed:?}");
    assert_eq!(renamed.field("alias"), Some("t"));
}

/// A `@base` inside a module's namespace makes the bare names of the program fail as owned
/// names.
#[test]
fn a_base_cannot_put_the_program_inside_a_module() {
    // A `@base` moves every bare name of the file at once, which
    // would merge the whole program into the instantiation.
    let errors = set(
        "
        @base <t::> .
        link(1, 2) .
        @use tc { edge: link } as t .
        spy(?x, ?y) :- secret(?x, ?y) .
        ",
        &[("tc", SECRETIVE)],
    )
    .expect_err("every name here resolves into the module's namespace");
    // The fact, the binding of the `@use` and the rule each write a name of the module.
    assert_eq!(errors.len(), 3, "{errors:?}");
    for problem in &errors {
        assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
        assert_eq!(problem.field("alias"), Some("t"));
    }
}

/// A predicate that a `@use` binds is checked for ownership like any other name that the
/// using program writes.
#[test]
fn what_a_use_passes_in_is_owned_like_anything_else() {
    // Binding another module's input to a module's private name reads
    // that name just as surely as mentioning it in a rule.
    let problem = load(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        @use id { src: <t::secret> } as leak .
        answer(?x, ?y) :- leak::copy(?x, ?y) .
        ",
        &[
            ("tc", SECRETIVE),
            (
                "id",
                "@input src . @output copy . copy(?x, ?y) :- src(?x, ?y) .",
            ),
        ],
    )
    .expect_err("`t::secret` is the module's name wherever it is written");
    assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
    assert_eq!(problem.field("alias"), Some("t"));
}

/// A module parameter without a default value, which the `@use` gives no value, is an error.
#[test]
fn a_module_parameter_without_a_value_is_an_error() {
    // A module's parameters are its own, so only the `@use` can give one a value,
    // and this `@use` gives none.
    let problem = run(
        "@use needy {} as n .",
        &[(
            "needy",
            "@output p . @parameter $limit . p(?x) :- ?x = $limit .",
        )],
    )
    .expect_err("nothing can give `$limit` a value");
    assert_eq!(
        problem.code(),
        codes::MODULE_PARAMETER_WITHOUT_VALUE,
        "{problem:?}"
    );
    assert_eq!(problem.field("name"), Some("limit"));
}

/// A value binding of a `@use` for a parameter that the module does not declare is an error.
#[test]
fn a_value_binding_must_name_a_declared_parameter() {
    let problem = run(
        "n(1) . @use small { number: n, $nonsense: 3 } as s .",
        &[(
            "small",
            "@input number . @output small . small(?x) :- number(?x) .",
        )],
    )
    .expect_err("the module declares no `$nonsense`");
    assert_eq!(problem.code(), codes::NO_SUCH_PARAMETER, "{problem:?}");
    assert_eq!(problem.field("name"), Some("nonsense"));
}

/// A module that declares an input twice is an error.
#[test]
fn an_input_declared_twice_is_an_error() {
    let problem = run(
        "@use two { edge: d } as t . d(1, 2) .",
        &[(
            "two",
            "@input edge .
@output r .
@input edge .
r(?x, ?y) :- edge(?x, ?y) .",
        )],
    )
    .expect_err("a module declares each input once");
    assert_eq!(problem.code(), codes::DUPLICATE_INPUT, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some("edge"));
}

/// A module's import is resolved against the module's directory,
/// not against the engine's import directory.
#[test]
fn a_modules_import_does_not_take_the_using_programs_base() {
    // The module writes `data.csv`. Whatever directory the program is
    // loaded against, this refers to the file next to the module.
    let mut engine = Engine::new();
    engine
        .register_module(
            "lib::loader",
            "@output rows . @import rows from csv { resource: \"data.csv\" } .",
        )
        .expect("the text is small");
    let source = "@use lib::loader {} as l .
seen(?x) :- l::rows(?x) .";
    let file = engine
        .register_source("main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine
        .set_import_directory("somewhere/else")
        .expect("the engine has no program");
    let problem = engine
        .set_program(program)
        .map_err(one_error)
        .and_then(|()| engine.reason())
        .expect_err("there is no such file");
    let resource = problem
        .field("resource")
        .expect("the problem names the file");
    assert!(
        resource.contains("lib") && resource.contains("data.csv"),
        "{resource}"
    );
    assert!(
        !resource.contains("somewhere"),
        "the engine's import directory is not the module's: {resource}"
    );
}

/// A module that writes a name of a module it uses fails as using an owned name.
#[test]
fn a_module_cannot_write_the_names_of_the_module_it_uses() {
    let problem = load(
        "
        link(1, 2) .
        @use outer { source: link } as o .
        answer(?x) :- o::out(?x) .
        ",
        &[
            ("inner", "@input src . @output p . p(?x) :- src(?x, _) ."),
            (
                "outer",
                "
                @input source .
                @output out .
                @use inner { src: source } as sub .
                <sub::p>(1000) .
                out(?x) :- sub::p(?x) .
                ",
            ),
        ],
    )
    .expect_err("`sub::p` is the nested instantiation's name");
    assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
    assert_eq!(problem.field("alias"), Some("sub"));
}

/// The error for an owned name notes what the name, as the file writes it, resolves to,
/// unless it is written as it resolves.
#[test]
fn an_owned_name_is_quoted_as_the_file_writes_it() {
    // Inside a module, the note names the prefixed name the module wrote.
    let problem = load(
        "@use outer as o .",
        &[
            ("inner", "@output p . p(1) ."),
            (
                "outer",
                "
                @prefix s: <sub::> .
                @output out .
                @use inner as sub .
                out(?x) :- s:p(?x) .
                ",
            ),
        ],
    )
    .expect_err("`s:p` resolves to the nested instantiation's name");
    assert_eq!(problem.code(), codes::OWNED_NAME, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "`s:p` resolves to `sub::p`"),
        "{problem:?}"
    );

    // A name written as it resolves needs no note.
    let problem = load(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        spy(?x, ?y) :- <t::secret>(?x, ?y) .
        ",
        &[("tc", SECRETIVE)],
    )
    .expect_err("`t::secret` is the module's name");
    assert!(problem.notes().is_empty(), "{problem:?}");
}

/// A module cannot read a parameter of the using program.
#[test]
fn a_module_cannot_read_the_using_programs_globals() {
    let problem = run(
        "
        @parameter $limit = 100 .
        n(1) .
        @use leaky { number: n } as s .
        ",
        &[(
            "leaky",
            "
            @input number .
            @output small .
            small(?x) :- number(?x), ?x < $limit .
            ",
        )],
    )
    .expect_err("the module declares no `$limit` of its own");
    assert_eq!(problem.code(), codes::UNDEFINED_PARAMETER, "{problem:?}");
    assert_eq!(problem.field("name"), Some("limit"));
}

/// A module passes one of its inputs to a module that offers it back.
/// If the program bound that input to a name that another module offers,
/// the name the module reads back stands for the predicate of the program.
#[test]
fn a_module_reads_back_an_input_bound_to_an_offered_name() {
    let engine = run(
        "
        d(1) .
        @use pass { inp: d } as a .
        @use outer { x: a::inp } as o .
        q(?v) :- o::out(?v) .
        ",
        &[
            ("pass", "@input inp . @output inp ."),
            (
                "outer",
                "
                @input x .
                @output out .
                @use pass { inp: x } as i .
                out(?v) :- i::inp(?v) .
                ",
            ),
        ],
    )
    .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(count(&engine, "q"), 1);
}

/// A module that uses itself is an error.
#[test]
fn a_module_that_uses_itself_is_an_error() {
    let problem = run(
        "
        d(1) .
        @use loop { x: d } as l .
        ",
        &[(
            "loop",
            "
            @input x .
            @output p .
            @use loop { x: q } as self .
            p(?a) :- self::p(?a) .
            q(1) .
            ",
        )],
    )
    .expect_err("the module uses itself");
    assert_eq!(problem.code(), codes::USED_IN_CYCLE, "{problem:?}");
    assert_eq!(problem.field("module"), Some("loop"));
}

/// An input bound to the module's own offer of that input is an error of the `@use`.
#[test]
fn an_input_bound_to_its_own_offer_is_a_cycle() {
    // The module offers its input, which the `@use` binds to that very offer,
    // so following the name never reaches a predicate.
    let problem = load(
        "
        @use pass { inp: a::inp } as a .
        q(?x) :- a::inp(?x) .
        ",
        &[("pass", "@input inp . @output inp .")],
    )
    .expect_err("the binding leads back to itself");
    assert_eq!(problem.code(), codes::PASSED_IN_CYCLE, "{problem:?}");
    assert_eq!(problem.field("module"), Some("a"));
    assert_eq!(problem.field("name"), Some("inp"));
}

/// Two instances whose inputs are bound to each other's offers are an error of each `@use`,
/// which names the offer that it binds.
#[test]
fn inputs_bound_to_each_others_offers_are_a_cycle() {
    let errors = set(
        "
        @use pass { inp: b::inp } as a .
        @use pass { inp: a::inp } as b .
        q(?x) :- a::inp(?x) .
        ",
        &[("pass", "@input inp . @output inp .")],
    )
    .expect_err("the bindings lead back to each other");
    let found: Vec<_> = errors
        .iter()
        .map(|problem| (problem.code(), problem.field("module")))
        .collect();
    assert_eq!(
        found,
        [
            (codes::PASSED_IN_CYCLE, Some("b")),
            (codes::PASSED_IN_CYCLE, Some("a")),
        ],
        "{errors:?}"
    );
}

/// A `@use` that leaves an input of the module unbound is an error.
#[test]
fn every_parameter_must_be_bound() {
    let problem = run("@use tc {} as t .", &[("tc", CLOSURE)]).expect_err("`edge` is unbound");
    assert_eq!(problem.code(), codes::INPUTS_UNBOUND, "{problem:?}");
    assert_eq!(problem.field("inputs"), Some("`edge`"));
}

/// A qualified name in a program without a `@use` is reported as a name without modules.
#[test]
fn a_reference_to_no_module_is_reported_as_one() {
    // Without a `@use`, linking changes nothing,
    // and translation is what finds the name.
    let problem = run("answer(?x) :- nope::p(?x) .", &[]).expect_err("there is no module `nope`");
    assert_eq!(
        problem.code(),
        codes::QUALIFIED_WITHOUT_MODULES,
        "{problem:?}"
    );
    assert_eq!(problem.field("module"), Some("nope"));
}

/// A reference to an alias that the program does not declare is an error that lists the
/// aliases in use.
#[test]
fn a_reference_to_an_alias_the_program_does_not_have_is_reported() {
    let problem = run(
        "
        link(1, 2) .
        @use tc { edge: link } as t .
        answer(?x, ?y) :- other::reach(?x, ?y) .
        ",
        &[("tc", CLOSURE)],
    )
    .expect_err("there is no module `other`");
    assert_eq!(problem.code(), codes::UNKNOWN_MODULE, "{problem:?}");
    assert_eq!(problem.field("module"), Some("other"));
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note.contains("the aliases in use are: t")),
        "{problem:?}"
    );
}

/// A module text registered with [register_module](Engine::register_module) is read instead
/// of a file.
#[test]
fn a_module_registered_in_memory_is_used_instead_of_the_disk() {
    // Nothing is on disk here at all.
    let engine = run(
        "
        link(1, 2) . link(2, 3) .
        @use nowhere::tc { edge: link } as t .
        ",
        &[("nowhere::tc", CLOSURE)],
    )
    .expect("the module came from memory");
    assert_eq!(count(&engine, "t::reach"), 3);
}

/// The name of a module file drops `.` steps and separates the parts by `/`.
#[test]
fn the_identity_of_a_path_ignores_the_steps_that_lead_nowhere() {
    assert_eq!(identity(Path::new("./tc.rls")), "tc.rls");
    assert_eq!(
        identity(&PathBuf::from(".").join("lib/tc.rls")),
        "lib/tc.rls"
    );

    // A rooted path keeps exactly one separator after its root.
    assert_eq!(identity(Path::new("/usr/lib/tc.rls")), "/usr/lib/tc.rls");
    #[cfg(windows)]
    assert_eq!(
        identity(Path::new(r"C:\tmp\lib\tc.rls")),
        "C:/tmp/lib/tc.rls"
    );
}

/// A module's import of a relative resource reads the file next to the module.
#[test]
fn a_modules_import_reads_from_where_the_module_is() {
    let mut engine = Engine::new();
    engine
        .register_module(
            "lib::loader",
            "@output rows . @import rows from csv { resource: \"data.csv\" } .",
        )
        .expect("the text is small");
    let source = "@use lib::loader {} as l .\nseen(?x) :- l::rows(?x) .";
    let file = engine
        .register_source("main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let problem = engine
        .set_program(program)
        .map_err(one_error)
        .and_then(|()| engine.reason())
        .expect_err("there is no such file");

    // What matters is *which* path it looked for.
    assert_eq!(problem.code(), codes::UNREADABLE, "{problem:?}");
    assert!(
        problem
            .field("resource")
            .is_some_and(|resource| resource.ends_with("lib/data.csv")),
        "{problem:?}"
    );
}

/// A chain of modules deeper than [MAX_DEPTH] is an error.
#[test]
fn a_module_chain_deeper_than_the_limit_is_an_error() {
    let mut engine = Engine::new();
    for level in 0..MAX_DEPTH + 2 {
        engine
            .register_module(
                &format!("m{level}"),
                format!(
                    "@output p . @use m{} {{}} as n .\np(?x) :- n::p(?x) .",
                    level + 1
                ),
            )
            .expect("the text is small");
    }

    let source = "@use m0 {} as m .";
    let file = engine
        .register_source("main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let problem = engine.try_link(program).expect_err("the chain is too deep");
    assert_eq!(problem.code(), codes::MODULES_TOO_DEEP, "{problem:?}");
}

/// A name that a module offers but never writes is reported with a warning.
#[test]
fn a_public_name_the_module_never_writes_is_reported() {
    let engine = run(
        "
        @use promises {} as g .
        answer(?x) :- g::real(?x) .
        ",
        &[("promises", "@output real, ghost . real(1) .")],
    )
    .expect("the program still loads");
    assert!(
        engine
            .reports()
            .iter()
            .any(|report| report.code() == codes::OFFERS_UNWRITTEN
                && report.field("names") == Some("`ghost`")),
        "{:?}",
        engine.reports()
    );
}

/// A name that a module offers but only reads is reported as never written.
#[test]
fn a_public_name_the_module_only_reads_is_reported() {
    // Reading a predicate does not fill it.
    let engine = run(
        "
        @use echo {} as e .
        answer(?x) :- e::copy(?x) .
        ",
        &[("echo", "@output copy, echo . copy(?x) :- echo(?x) .")],
    )
    .expect("the program still loads");
    assert!(
        engine
            .reports()
            .iter()
            .any(|report| report.code() == codes::OFFERS_UNWRITTEN
                && report.field("names") == Some("`echo`")),
        "{:?}",
        engine.reports()
    );
}

/// The names that a module used twice offers but never writes are reported once.
#[test]
fn a_module_used_twice_reports_its_unwritten_names_once() {
    let engine = run(
        "
        @use promises {} as g .
        @use promises {} as h .
        ",
        &[("promises", "@output real, ghost . real(1) .")],
    )
    .expect("the program still loads");
    let reports = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::OFFERS_UNWRITTEN)
        .count();
    assert_eq!(reports, 1, "{:?}", engine.reports());
}

/// The error for unbound inputs names them as a `@use` binds them, not as they resolve.
#[test]
fn inputs_are_listed_as_a_use_binds_them() {
    // The module's base makes `edge` an IRI, but a `@use` still binds it as `edge`.
    let problem = run(
        "@use based {} as b .",
        &[(
            "based",
            "@base <https://example.org/> . @input edge . @output reach . \
             reach(?x) :- edge(?x) .",
        )],
    )
    .expect_err("`edge` is unbound");
    assert_eq!(problem.code(), codes::INPUTS_UNBOUND, "{problem:?}");
    assert_eq!(problem.field("inputs"), Some("`edge`"));
}

/// A module that declares two base IRIs is an error.
#[test]
fn a_module_with_two_base_iris_is_an_error() {
    let problem = load(
        "@use based {} as b .",
        &[(
            "based",
            "@base <https://example.org/> . @base <https://example.com/> . @output p . p(1) .",
        )],
    )
    .expect_err("a file declares one base IRI");
    assert_eq!(problem.code(), codes::CONFLICTING_BASE, "{problem:?}");
}

/// Every syntax error of a module file is reported, in the file and without a label at the
/// `@use`, whether the `@use` names the file or a block of it.
#[test]
fn the_syntax_errors_of_a_module_file_are_all_reported_in_the_file() {
    let module = "@module blk { @output p . p(1) . }\n@output q .\nq(2 .\nq(3 .\n";
    for program in ["@use lib {} as a .", "@use lib::blk {} as a ."] {
        let mut engine = Engine::new();
        engine
            .register_module("lib", module)
            .expect("the name is a module name");
        let report = engine.check_program_text("main.rls", program);
        let errors: Vec<&Diagnostic> = report
            .diagnostics()
            .iter()
            .filter(|diagnostic| diagnostic.severity() == Severity::Error)
            .collect();

        let mut lines: Vec<Option<u32>> = errors
            .iter()
            .map(|error| {
                let [label] = error.labels() else {
                    panic!("one label: {error:?}");
                };
                let location = label.location.as_ref()?;
                (location.source.as_deref() == Some("lib.rls")).then_some(location.line)
            })
            .collect();
        lines.sort_unstable();
        assert_eq!(lines, [Some(3), Some(4)], "{program}: {errors:?}");
    }
}

/// One check reads each module file once, however many of its linkings use the file:
/// that of the program, those of its blocks, and those of the checks of its modules.
#[test]
fn a_check_registers_each_module_file_once() {
    let mut engine = Engine::new();
    for (name, text) in [
        ("inner", "@output p .\np(1) .\n"),
        (
            "lib",
            "@use inner {} as i .\n@output q .\nq(?x) :- i::p(?x) .\n",
        ),
    ] {
        engine
            .register_module(name, text)
            .expect("the name is a module name");
    }

    let report = engine.check_program_text(
        "main.rls",
        "@use lib {} as a .\n\
         @use lib {} as b .\n\
         @module one { @use lib {} as l . @output r . r(?x) :- l::q(?x) . }\n\
         @module two { @use lib {} as l . @output r . r(?x) :- l::q(?x) . }\n\
         s(?x) :- a::q(?x), b::q(?x) .\n\
         @output s .\n",
    );
    assert!(
        report.diagnostics().is_empty(),
        "{:?}",
        report.diagnostics()
    );

    for name in ["lib.rls", "inner.rls"] {
        let files = engine
            .sources
            .iter()
            .filter(|source| source.name == name)
            .filter(|source| engine.sources.instances(source.file).is_empty())
            .count();
        assert_eq!(files, 1, "{name}");
    }
}

/// A check reports each syntax error of a module file once,
/// however many `@use`s of the program and of its blocks name the file.
#[test]
fn a_check_reports_the_syntax_errors_of_a_module_file_once() {
    let mut engine = Engine::new();
    engine
        .register_module("lib", "@output q .\nq(2 .\nq(3 .\n")
        .expect("the name is a module name");
    let report = engine.check_program_text(
        "main.rls",
        "@use lib {} as a .\n@use lib {} as b .\n@module blk { @use lib {} as l . }\n",
    );
    let mut lines: Vec<u32> = report
        .diagnostics()
        .iter()
        .filter(|diagnostic| diagnostic.severity() == Severity::Error)
        .filter_map(|diagnostic| Some(diagnostic.location()?.line))
        .collect();
    lines.sort_unstable();
    assert_eq!(lines, [2, 3], "{:?}", report.diagnostics());
}

/// A block reads no `@base` and no `@prefix` of the file around it,
/// so a conflict among those is a problem of the file, and none of a program that uses the block.
#[test]
fn a_conflict_around_a_block_is_no_problem_of_the_block() {
    let module = "@base <https://example.org/> . @base <https://example.com/> .\n\
                  @prefix ex: <https://example.org/> . @prefix ex: <https://example.com/> .\n\
                  @module blk { @output p . p(1) . }";
    load("@use lib::blk {} as b .", &[("lib", module)]).expect("the block declares no conflict");

    let problem = load("@use lib {} as l .", &[("lib", module)])
        .expect_err("the file declares two base IRIs");
    assert_eq!(problem.code(), codes::CONFLICTING_BASE, "{problem:?}");
}

/// A module file, and a block, that declare two IRIs for one prefix are an error.
#[test]
fn a_module_with_two_iris_for_a_prefix_is_an_error() {
    let twice = "@prefix ex: <https://example.org/> . @prefix ex: <https://example.com/> . \
                 @output p . p(ex:k) .";
    let problem = load("@use prefixed {} as p .", &[("prefixed", twice)])
        .expect_err("a prefix has one IRI in a file");
    assert_eq!(problem.code(), codes::CONFLICTING_PREFIX, "{problem:?}");

    let problem = load(&format!("@module m {{ {twice} }}\n@use m .\n"), &[])
        .expect_err("a prefix has one IRI in a block");
    assert_eq!(problem.code(), codes::CONFLICTING_PREFIX, "{problem:?}");
}

/// Linking returns a program without a `@use` unchanged.
#[test]
fn a_program_without_modules_links_to_itself() {
    let mut engine = Engine::new();
    let (program, _) = Program::parse("p(1) . q(?x) :- p(?x) .");
    let linked = engine.try_link(program.clone()).expect("nothing to link");
    assert_eq!(linked.program, program);
}

/// A warning about a rule of a nested module is labeled with every enclosing instance.
#[test]
fn a_warning_in_a_nested_module_names_every_instance() {
    let engine = load(
        "
        word(\"a\") . value(1) .
        @use outer { w: word, v: value } as one .
        ",
        &[
            (
                "outer",
                "@input w . @input v . @output dead .
@use dead { w: w, v: v } as two .
dead(?x) :- two::dead(?x) .",
            ),
            (
                "dead",
                "@input w . @input v . @output dead .
dead(?x) :- w(?x), v(?x) .",
            ),
        ],
    )
    .expect("the program loads");
    let report = engine
        .reports()
        .iter()
        .find(|report| report.code() == codes::NEVER_FIRES)
        .expect("the inner rule never fires");
    let labels: Vec<&str> = report
        .labels()
        .iter()
        .map(|label| label.message.as_str())
        .filter(|message| message.starts_with("in module"))
        .collect();
    assert_eq!(labels, ["in module `one`", "in module `two`"], "{report:?}");
}

/// The error for a missing module with a hyphen in its name notes the file looked for.
#[test]
fn a_missing_hyphenated_module_is_named_by_its_file() {
    let problem = run("@use my-lib {} as m .", &[]).expect_err("there is no module");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "looked for `my-lib.rls`"),
        "{problem:?}"
    );
}

/// Outside a module root, `super` can lead above the program's directory.
#[test]
fn super_can_lead_above_the_programs_directory() {
    // Within the program's tree nothing bounds `super`, so a module
    // checked on its own links as it does when used.
    let engine = run(
        "
        link(1, 2) .
        @use super::shared::tc { edge: link } as t .
        ",
        &[("super::shared::tc", CLOSURE)],
    )
    .expect("the module links");
    assert_eq!(count(&engine, "t::reach"), 1);
}

/// A module root's modules can be named from a module in another directory.
#[test]
fn a_root_names_its_modules_from_anywhere() {
    let mut engine = Engine::new();
    engine
        .register_module_root("shared", "nowhere")
        .expect("`shared` names a root");
    engine
        .register_module("shared::closure", CLOSURE)
        .expect("the name is a module name");
    engine
        .register_module("lib::tc", forwarding("shared::closure"))
        .expect("the name is a module name");
    let engine = run_in(
        engine,
        "link(1, 2) . link(2, 3) .\n@use lib::tc { edge: link } as t .",
    )
    .expect("the modules link");
    assert_eq!(count(&engine, "t::reach"), 3);
}

/// A module name of a single part names the module next to the program, even if it is the
/// name of a root.
#[test]
fn a_single_name_never_names_a_root() {
    let mut engine = Engine::new();
    engine
        .register_module_root("shared", "nowhere")
        .expect("`shared` names a root");
    engine
        .register_module("shared", "@output p . p(1) .")
        .expect("the name is a module name");
    let engine = run_in(engine, "@use shared {} as s .\nq(?x) :- s::p(?x) .")
        .expect("`shared` is the module next to the program");
    assert_eq!(count(&engine, "q"), 1);
}

/// A `super` step that leads out of a module root is an error.
#[test]
fn super_cannot_lead_out_of_a_root() {
    let mut engine = Engine::new();
    engine
        .register_module_root("shared", "nowhere")
        .expect("`shared` names a root");
    engine
        .register_module(
            "shared::tc",
            "@output p . @use super::outside {} as o . p(?x) :- o::p(?x) .",
        )
        .expect("the name is a module name");
    let problem = run_in(engine, "@use shared::tc {} as t .").expect_err("`super` leaves the root");
    assert_eq!(problem.code(), codes::LEAVES_ROOT, "{problem:?}");
    assert_eq!(problem.field("module"), Some("super::outside"));
    assert_eq!(problem.field("root"), Some("shared"));
}

/// A module name that begins with a root is an error where a directory of the root's name
/// lies next to the `@use`.
#[test]
fn a_root_and_a_directory_of_its_name_are_ambiguous() {
    let mut engine = Engine::new();
    engine
        .register_module_root("shared", "nowhere")
        .expect("`shared` names a root");
    for (name, text) in [
        ("shared::closure", CLOSURE.to_owned()),
        ("lib::shared::closure", CLOSURE.to_owned()),
        ("lib::tc", forwarding("shared::closure")),
    ] {
        engine
            .register_module(name, text)
            .expect("the name is a module name");
    }

    let problem = run_in(engine, "link(1, 2) .\n@use lib::tc { edge: link } as t .")
        .expect_err("`shared` is the root and a directory next to `lib/tc.rls`");
    assert_eq!(problem.code(), codes::AMBIGUOUS_ROOT, "{problem:?}");
    assert_eq!(problem.field("root"), Some("shared"));
}

/// A module root must be named by one plain name other than `super`,
/// and a registered module text by a module name.
#[test]
fn a_root_is_named_by_one_plain_name() {
    let mut engine = Engine::new();
    for name in ["a::b", "super", "super::a", "", "\"a\""] {
        let problem = engine
            .register_module_root(name, "nowhere")
            .expect_err("it is not a root name");
        assert_eq!(problem.code(), codes::NOT_A_ROOT_NAME, "{name:?}");
    }

    let problem = engine
        .register_module("lib/tc.rls", CLOSURE)
        .expect_err("a path is not a module name");
    assert_eq!(problem.code(), codes::EXPECTED, "{problem:?}");
}

/// Registering a module text again under the same name replaces the text.
#[test]
fn registering_a_module_again_replaces_its_text() {
    let mut engine = Engine::new();
    engine
        .register_module("constants", "@output pi . pi(3) .")
        .expect("the name is a module name");
    engine
        .register_module("constants", "@output pi . pi(3) . pi(4) .")
        .expect("the name is a module name");
    let engine = run_in(
        engine,
        "@use constants {} as c .\nanswer(?x) :- c::pi(?x) .",
    )
    .expect("the program loads");
    assert_eq!(count(&engine, "answer"), 2);
}

/// The error for a missing module names it as written and notes the path looked for.
#[test]
fn a_missing_module_is_named_as_written_and_located_by_its_path() {
    let problem = run("@use lib::missing {} as m .", &[]).expect_err("there is no module");
    assert_eq!(problem.code(), codes::NO_SUCH_MODULE, "{problem:?}");
    assert_eq!(problem.field("module"), Some("lib::missing"));
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "looked for `lib/missing.rls`"),
        "{problem:?}"
    );
}

/// A module name finds a file only if every part matches a directory or the file exactly,
/// case included, and a directory is not a module.
#[test]
fn module_names_match_file_names_exactly() {
    let temporary = directory_with(&[("lib/tc.rls", CLOSURE), ("graph/x.rls", "")]);
    let directory = temporary.path();

    // A part differing in case names no module, whatever the filesystem.
    for (name, found) in [("lib::Tc", "`tc.rls`"), ("Lib::tc", "`lib`")] {
        let problem = link_in(
            directory,
            &format!("link(1, 2) .\n@use {name} {{ edge: link }} as t ."),
        )
        .expect_err(name);
        assert_eq!(problem.code(), codes::NO_SUCH_MODULE, "{problem:?}");
        assert!(
            problem.notes().iter().any(|note| note.contains(found)),
            "{problem:?}"
        );
    }

    // Named exactly, the module is found.
    link_in(
        directory,
        "link(1, 2) .\n@use lib::tc { edge: link } as t .",
    )
    .expect("the module is there");

    // A directory is no module, and the note says how to name one in it.
    let problem = link_in(directory, "@use graph {} as g .").expect_err("it is a directory");
    assert_eq!(problem.code(), codes::NO_SUCH_MODULE, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note.contains("`graph::name`")),
        "{problem:?}"
    );
}

/// A module root reads its modules from its directory on disk.
#[test]
fn a_root_reads_its_modules_from_its_directory() {
    let library = directory_with(&[
        ("closure.rls", CLOSURE),
        ("graph/tc.rls", &forwarding("super::closure")),
    ]);
    let program = directory_with(&[]);
    let link = |source: &str| {
        let mut engine = Engine::new();
        engine
            .register_module_root("shared", library.path())
            .expect("`shared` names a root");
        let file = engine
            .register_source(program.path().join("main.rls").to_string_lossy(), source)
            .expect("the text is small");
        let (parsed, diagnostics) = Program::parse_with_file(source, file);
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        engine.try_link(parsed)
    };
    let source = "link(1, 2) .\n@use shared::graph::tc { edge: link } as t .";
    link(source).expect("the root's modules link");

    // A directory of the root's name next to the program makes the name ambiguous.
    fs::create_dir_all(program.path().join("shared")).expect("the directory is created");
    let problem = link(source).expect_err("`shared` is a directory here too");
    assert_eq!(problem.code(), codes::AMBIGUOUS_ROOT, "{problem:?}");
}

/// The modules of a program whose text is not registered get source ids of their own,
/// so that each `@use` of the program is resolved against the working directory.
#[test]
fn an_unregistered_program_shares_no_file_id_with_its_modules() {
    let mut engine = Engine::new();
    for name in ["sub::a", "sub::b"] {
        engine
            .register_module(name, CLOSURE)
            .expect("the name is a module name");
    }

    // The program is parsed with the source id 0, and its text is not registered.
    let (parsed, diagnostics) = Program::parse(
        "link(1, 2) .\n@use sub::a { edge: link } as x .\n@use sub::b { edge: link } as y .",
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.try_link(parsed).expect("the modules link");

    let names: Vec<&str> = engine.sources().map(|source| source.name).collect();
    assert!(names.contains(&"sub/a.rls"), "{names:?}");
    assert!(names.contains(&"sub/b.rls"), "{names:?}");
    assert_eq!(engine.source_name(SourceId::new(0)), None);
}

/// The atoms of an import's `where` clause name predicates of the module like any other
/// statement does, so an instance renames them with the rest.
#[test]
fn an_instance_renames_the_where_clause_of_its_imports() {
    let module = r#"@output anc .
anc(<urn:a>) .
anc(?p) :- parent(?c, ?p) .
@import parent(?c, ?p) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?c ?p WHERE { ?c <urn:parent> ?p }"
} where anc(?c) .
"#;
    let mut engine = Engine::new();
    engine
        .register_module("family", module)
        .expect("the name is a module name");
    let (parsed, diagnostics) = Program::parse("@use family as f .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let linked = engine
        .try_link(parsed)
        .expect("the module links")
        .program
        .to_string();

    // The instance owns `anc` and `parent`, so no statement names them bare.
    assert!(!linked.contains("where anc("), "{linked}");
    assert!(linked.contains("where <f::anc>("), "{linked}");
}

/// The query of a module's SPARQL import is read with the prefixes and the base of the
/// module, here a block, or with the import's `base` option,
/// and not with those of the using program.
#[test]
fn a_modules_query_is_read_in_the_modules_scope() {
    let module = r#"@module m {
    @prefix ex: <http://lib.example/> .
    @base <http://lib.example/base/> .
    @output q, r .
    @import q from sparql {
        endpoint: <http://example.org/sparql>,
        query: "SELECT ?x WHERE { ?x a ex:Thing ; <rel> ?y }"
    } .
    @import r from sparql {
        endpoint: <http://example.org/sparql>,
        base: ex:,
        query: "SELECT ?x WHERE { ?x <rel> ?y }"
    } .
}
"#;
    let mut engine = Engine::new();
    engine
        .register_module("lib", module)
        .expect("the name is a module name");
    let (parsed, diagnostics) = Program::parse(
        "@prefix ex: <http://program.example/> .\n@base <http://program.example/> .\n\
         @use lib::m .",
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let linked = engine
        .try_link(parsed)
        .expect("the module links")
        .program
        .to_string();
    assert!(linked.contains("<http://lib.example/Thing>"), "{linked}");
    assert!(linked.contains("<http://lib.example/base/rel>"), "{linked}");
    assert!(linked.contains("<http://lib.example/rel>"), "{linked}");
    assert!(!linked.contains("program.example/Thing"), "{linked}");
}

/// A module's query cannot use a prefix that only the using program declares.
#[test]
fn a_modules_query_does_not_take_the_using_programs_prefixes() {
    let module = r#"@output q .
@import q from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?x WHERE { ?x a ex:Thing }"
} .
"#;
    let mut engine = Engine::new();
    engine
        .register_module("lib", module)
        .expect("the name is a module name");
    let (parsed, diagnostics) =
        Program::parse("@prefix ex: <http://program.example/> .\n@use lib .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let problem = engine
        .try_link(parsed)
        .expect_err("the module does not declare `ex:`");
    assert_eq!(problem.code(), codes::NOT_A_SPARQL_QUERY, "{problem:?}");
}

/// The keywords in a module's import options are matched by their spelling, as in the
/// program itself: the column formats, the `on_error` mode, and the names of headers.
#[test]
fn an_instance_keeps_the_keywords_of_its_import_options() {
    let module = r#"@base <http://example.org/module/> .
@output rows .
@import rows from csv {
    resource: "https://example.org/rows.csv",
    format: (string, int, skip),
    on_error: warn,
    http_headers: { Accept: "text/csv" }
} .
"#;
    let mut engine = Engine::new();
    engine
        .register_module("lib::rows", module)
        .expect("the name is a module name");
    engine
        .register_resource("https://example.org/rows.csv", b"a,1,x\nb,2,y\n".to_vec())
        .expect("the engine has no program");

    let engine = run_in(
        engine,
        "@use lib::rows {} as l .\nseen(?x, ?n) :- l::rows(?x, ?n) .",
    )
    .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(count(&engine, "seen"), 2);
}

/// The declared type of a module's parameter is a name of the module, resolved in its scope.
#[test]
fn an_instance_resolves_the_type_of_a_parameter() {
    let module = "@base <http://example.org/module/> .
@output out .
@type point = point(int, int) .
@parameter $p: point = point(1, 2) .
out($p) .
";
    let engine = run(
        "@use lib::points {} as l .\nseen(?x) :- l::out(?x) .",
        &[("lib::points", module)],
    )
    .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(count(&engine, "seen"), 1);
}

/// The field names of a module's map type are resolved in its scope, as the keys of its map
/// values are.
#[test]
fn an_instance_resolves_the_field_names_of_a_map_type() {
    let module = "@base <http://example.org/module/> .
@output out .
@type conf = conf{ host: string } .
@declare out(conf) .
out(conf{host: \"a\"}) .
";
    let engine = run(
        "@use lib::confs {} as l .\nseen(?x) :- l::out(?x) .",
        &[("lib::confs", module)],
    )
    .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(count(&engine, "seen"), 1);
}

/// A type name that cannot be found is shown where it is written:
/// in a module's file, behind an alias, and with an alias that no `@use` has.
#[test]
fn an_unknown_type_name_is_shown_where_it_is_written() {
    let wit = "@output typed .\n@type wrapped = wrap(int) .\n@declare typed(wrapped) .\ntyped(wrap(1)) .\n";

    // The module names a type that only the program around it defines.
    let user = "@input e .\n@output o .\n@declare o(point) .\no(?x) :- e(?x) .\n";
    let problem = run(
        "@type point = point(int, int) .\ne(point(1, 2)) .\n@use lib::user { e: e } as m .\nr(?x) :- m::o(?x) .",
        &[("lib::user", user)],
    )
    .expect_err("the module does not see the type");
    assert_eq!(problem.code(), codes::UNKNOWN_TYPE, "{problem:?}");
    assert!(!problem.labels().is_empty(), "{problem:?}");

    // The program names a type that the module does not define.
    let problem = run(
        "@use lib::wit {} as w .\n@declare mine(w::nope) .",
        &[("lib::wit", wit)],
    )
    .expect_err("the module has no such type");
    assert_eq!(problem.code(), codes::UNKNOWN_TYPE, "{problem:?}");
    assert_eq!(problem.labels().len(), 1, "{problem:?}");
    assert_eq!(
        problem.labels()[0].location.as_ref().map(|at| at.line),
        Some(2),
        "{problem:?}"
    );

    // The program names a type behind an alias that no `@use` has.
    let problem = run(
        "@use lib::wit {} as w .\nl(1) .\nr(?x) :- l(?x), isType(?x, v::wrapped) .",
        &[("lib::wit", wit)],
    )
    .expect_err("no `@use` has the alias");
    assert_eq!(problem.code(), codes::UNKNOWN_MODULE, "{problem:?}");
    assert_eq!(
        problem.labels()[0].location.as_ref().map(|at| at.line),
        Some(3),
        "{problem:?}"
    );
}
