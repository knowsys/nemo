//! Settings changed after the program is set: each takes effect for the engine's program at
//! once, and gives the facts that it gives when it is changed before.
//! What a `@use` finds is the exception: it takes effect when a program is linked.

use nemo::{codes, engine::Engine};
use nemo_physical::diagnostics::{Code, Diagnostic};

use crate::common::{Reads, TempDirectory, extend, one_error, parse, rows};

/// The program of the tests of resources: two imports, each the only source of a predicate.
const TWO_IMPORTS: &str = r#"@import p from csv { resource: "p.csv", format: (int) } .
@import r from csv { resource: "r.csv", format: (int) } .
q(?x) :- p(?x) .
s(?x) :- r(?x) .
@output q, s ."#;

/// Bytes registered after the program are read by the next run, as bytes registered before are,
/// and bytes equal to those registered are not read again.
#[test]
fn a_resource_registered_after_the_program_is_read_again() {
    let mut before = Engine::new();
    before
        .register_resource("p.csv", b"2\n3\n".to_vec())
        .expect("the engine has no program");
    before
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    before
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    before.reason().expect("reasoning reaches the fixpoint");

    let mut engine = Engine::new();
    let reads = Reads::install(&mut engine);
    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    assert_eq!(reads.take(), ["p.csv", "r.csv"]);

    engine
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the program takes the bytes");
    engine
        .register_resource("p.csv", b"2\n3\n".to_vec())
        .expect("the program takes the bytes");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        reads.take(),
        ["p.csv"],
        "only the changed resource is read again"
    );
    assert_eq!(rows(&mut engine, "q"), rows(&mut before, "q"));
    assert_eq!(rows(&mut engine, "s"), rows(&mut before, "s"));
}

/// An import directory set after the program moves the imports that read a relative path,
/// as one set before does, and leaves those that read a URL.
#[test]
fn an_import_directory_set_after_the_program_moves_its_imports() {
    const SOURCE: &str = r#"@import p from csv { resource: "p.csv", format: (int) } .
@import r from csv { resource: "https://example.org/r.csv", format: (int) } .
q(?x) :- p(?x) .
s(?x) :- r(?x) .
@output q, s ."#;
    let first = TempDirectory::new();
    let second = TempDirectory::new();
    std::fs::write(first.path().join("p.csv"), "1\n").expect("the temp file writes");
    std::fs::write(second.path().join("p.csv"), "2\n3\n").expect("the temp file writes");
    let load = |engine: &mut Engine| {
        engine
            .register_resource("https://example.org/r.csv", b"5\n".to_vec())
            .expect("the engine has no program");
        engine
            .set_program(parse(SOURCE))
            .expect("the program is set");
        engine.reason().expect("reasoning reaches the fixpoint");
    };

    let mut before = Engine::new();
    before
        .set_import_directory(second.path())
        .expect("the engine has no program");
    load(&mut before);

    let mut engine = Engine::new();
    let reads = Reads::install(&mut engine);
    engine
        .set_import_directory(first.path())
        .expect("the engine has no program");
    load(&mut engine);
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    assert_eq!(reads.take().len(), 2);

    engine
        .set_import_directory(second.path())
        .expect("the program takes the directory");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        reads.take().len(),
        1,
        "only the import of a file is read again"
    );
    assert_eq!(rows(&mut engine, "q"), rows(&mut before, "q"));
    assert_eq!(rows(&mut engine, "s"), rows(&mut before, "s"));
}

/// The program of the tests of modules, which reads `p` of the module `m`.
const USES_M: &str = "q(?x) :- m::p(?x) .\n@output q .";

/// A module text set after the program leaves the engine's program as it is,
/// and the next program is linked with it.
/// So a module and the program that uses it change together.
#[test]
fn a_module_text_set_after_the_program_is_read_by_the_next_program() {
    let uses = |offered: &str| {
        format!("@use lib::m {{}} as m .\nq(?x) :- m::{offered}(?x) .\n@output q .")
    };
    let mut engine = Engine::new();
    engine
        .register_module("lib::m", "@output p . p(1) .")
        .expect("the engine has no program");
    engine
        .set_program(parse(&uses("p")))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    // The engine's program does not fit this text.
    engine
        .register_module("lib::m", "@output other . other(2) . other(3) .")
        .expect("the text is not linked");
    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    engine
        .set_program(parse(&uses("p")))
        .expect_err("the module offers no `p`");
    engine
        .set_program(parse(&uses("other")))
        .expect("the program fits the text");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2", "3"]);
}

/// A change of a setting reads no module:
/// the engine's program keeps the modules that it was linked with,
/// and the warning of linking them, also when the program does not fit a text registered since.
/// An extension links the program again, with that text.
#[test]
fn a_setting_leaves_the_program_with_the_modules_that_it_read() {
    let reported =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let source = "@parameter $limit: int = 5 .\n\
                  @use lib::m {} as m .\n\
                  q(?x) :- m::p(?x), ?x < $limit .\n\
                  @output q .";
    let mut engine = Engine::new();
    engine
        .register_module("lib::m", "@output p, ghost . p(1) . p(2) .")
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);

    // The engine's program does not fit this text.
    engine
        .register_module("lib::m", "@output other . other(1) .")
        .expect("the text is not linked");
    engine
        .set_parameter("limit", 2)
        .expect("the setting reads no module");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    let refused = one_error(extend(&mut engine, "r(1) .").expect_err("the module offers no `p`"));
    assert_eq!(refused.code(), codes::NOT_OFFERED);
}

/// A module root set after the program leaves the engine's program as it is,
/// and the next program is linked with it.
#[test]
fn a_module_root_set_after_the_program_is_read_by_the_next_program() {
    let first = TempDirectory::new();
    let second = TempDirectory::new();
    std::fs::write(first.path().join("m.rls"), "@output p . p(1) .").expect("the temp file writes");
    std::fs::write(
        second.path().join("m.rls"),
        "@output other . other(2) . other(3) .",
    )
    .expect("the temp file writes");
    let uses = |offered: &str| {
        format!("@use shared::m {{}} as m .\nq(?x) :- m::{offered}(?x) .\n@output q .")
    };

    let mut engine = Engine::new();
    engine
        .register_module_root("shared", first.path())
        .expect("the engine has no program");
    engine
        .set_program(parse(&uses("p")))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    // The engine's program does not fit the module of this root.
    engine
        .register_module_root("shared", second.path())
        .expect("the root is not linked");
    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    engine
        .set_program(parse(&uses("other")))
        .expect("the program fits the module of the root");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2", "3"]);
}

/// The warnings of reading an import stay while its rows are stored,
/// also when a setting stages the program again.
#[test]
fn the_warnings_of_a_read_import_outlast_a_setting() {
    let reported =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let mut engine = Engine::new();
    let reads = Reads::install(&mut engine);
    engine
        .register_resource("odd.csv", b"1\nx\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@parameter $limit: int = 5 .
               @import odd from csv { resource: "odd.csv", format: (int) } .
               q(?x) :- odd(?x) .
               limit($limit) .
               @output q, limit ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(reported(&engine), [codes::MALFORMED_ROWS]);
    assert_eq!(reads.take(), ["odd.csv"]);

    engine
        .set_parameter("limit", 0)
        .expect("the program takes the value");
    assert_eq!(reported(&engine), [codes::MALFORMED_ROWS]);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(reads.take().is_empty(), "the import is not read again");
    assert_eq!(reported(&engine), [codes::MALFORMED_ROWS]);
    assert_eq!(rows(&mut engine, "limit"), ["0"]);
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// Bytes registered for a resource that a run read without rows are read by the next run,
/// as bytes registered before the program are.
#[test]
fn a_resource_set_after_an_import_read_no_rows_is_read() {
    const SOURCE: &str = r#"@import p from csv { resource: "p.csv" } .
@output p ."#;

    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", Vec::<u8>::new())
        .expect("the engine has no program");
    engine
        .set_program(parse(SOURCE))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(rows(&mut engine, "p").is_empty());

    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the program takes the bytes");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["1"]);
}

/// The warnings of linking the program stay when a read import reads its resource again.
#[test]
fn the_warnings_of_linking_outlast_a_resource_read_again() {
    let reported =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let source = "@use promises {} as g .\n\
                  @import p from csv { resource: \"p.csv\", format: (int) } .\n\
                  answer(?x) :- g::real(?x) .\n\
                  q(?x) :- p(?x) .\n";

    let mut engine = Engine::new();
    engine
        .register_module("promises", "@output real, ghost . real(1) .")
        .expect("the engine has no program");
    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);

    engine
        .register_resource("p.csv", b"2\n".to_vec())
        .expect("the program takes the bytes");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);

    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2"]);
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);
}

/// Bytes registered for an import that a run read end the fixpoint until the next run reads
/// them, and bytes equal to those registered keep it.
#[test]
fn a_resource_that_is_read_again_ends_the_fixpoint() {
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(engine.is_at_fixpoint());

    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the bytes are those registered");
    assert!(engine.is_at_fixpoint(), "the same bytes");
    engine
        .register_resource("p.csv", b"2\n".to_vec())
        .expect("the program takes the bytes");
    assert!(!engine.is_at_fixpoint(), "new bytes");

    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(engine.is_at_fixpoint());
    assert_eq!(rows(&mut engine, "q"), ["2"]);
}

/// A removed resource is read as one that was never registered: the next run reads its
/// import again, which finds no resource in an engine that reads no files.
/// The other imports keep their rows.
#[test]
fn a_removed_resource_is_read_as_one_that_was_never_registered() {
    let mut engine = Engine::new();
    let reads = Reads::install(&mut engine);
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(reads.take(), ["p.csv", "r.csv"]);

    // The name is a path, in any writing.
    assert!(
        engine
            .unregister_resource("./p.csv")
            .expect("no reasoning is suspended")
    );
    assert!(!engine.is_at_fixpoint(), "an import is read again");
    let refused = engine.reason().expect_err("`p.csv` is not registered");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("p.csv"));
    assert!(reads.take().is_empty(), "`r.csv` is not read again");

    assert!(
        !engine
            .unregister_resource("p.csv")
            .expect("no reasoning is suspended"),
        "nothing is registered under the name"
    );

    engine
        .register_resource("p.csv", b"2\n".to_vec())
        .expect("the resource is registered");
    engine.reason().expect("both resources are registered");
    assert_eq!(reads.take(), ["p.csv"]);
    assert_eq!(rows(&mut engine, "q"), ["2"]);
    assert_eq!(rows(&mut engine, "s"), ["5"]);
}

/// An import reads the file of its path once the resource that stood in for the file is
/// removed.
#[test]
fn an_import_reads_its_file_once_its_resource_is_removed() {
    let directory = TempDirectory::new();
    let file = directory.path().join("p.csv");
    std::fs::write(&file, "7\n").expect("the temp file writes");
    let name = file.to_str().expect("the temp path is UTF-8");
    let source =
        format!(r#"@import p from csv {{ resource: "{name}", format: (int) }} . @output p ."#);

    let mut engine = Engine::new();
    engine
        .register_resource(name, b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(&source))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["1"]);

    assert!(
        engine
            .unregister_resource(name)
            .expect("no reasoning is suspended")
    );
    engine.reason().expect("the file is read");
    assert_eq!(rows(&mut engine, "p"), ["7"]);
}

/// An engine that reads no files refuses an import of a resource that it was not given,
/// with the resource as a field, and reads the resource once it is registered.
#[test]
fn an_engine_without_file_access_reads_only_registered_resources() {
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");

    let refused = engine
        .reason()
        .expect_err("the resource `p.csv` was not given");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("p.csv"));
    assert_eq!(refused.message(), "cannot find resource `p.csv`");

    engine
        .register_resource("p.csv", b"1\n".to_vec())
        .expect("the resource is registered");
    engine.reason().expect("both resources are registered");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// An import whose number of arguments only its data shows is refused in the same way.
#[test]
fn an_engine_without_file_access_does_not_look_for_the_width_of_a_file() {
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "wide.csv" } . @output p ."#,
        ))
        .expect("the program is set");

    let refused = engine.reason().expect_err("the resource was not given");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("wide.csv"));
}

/// A `@use` reads a module from the resource that is registered under the path of the module's
/// file.
/// A resource registered or removed after the program leaves the engine's program as it is,
/// and the next program is linked with the resources that are registered then.
/// So a module file and the program that uses it change together.
#[test]
fn a_use_reads_a_module_from_a_registered_resource() {
    let uses = |offered: &str| {
        format!("@use lib::m {{}} as m .\nq(?x) :- m::{offered}(?x) .\n@output q .")
    };
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("lib/m.rls", b"@output p . p(1) .".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(&uses("p")))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    // The engine's program does not fit this text.
    engine
        .register_resource(
            "lib/m.rls",
            b"@output other . other(2) . other(3) .".to_vec(),
        )
        .expect("the text is not linked");
    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    let refused = one_error(
        engine
            .set_program(parse(&uses("p")))
            .expect_err("the module offers no `p`"),
    );
    assert_eq!(refused.code(), codes::NOT_OFFERED);
    engine
        .set_program(parse(&uses("other")))
        .expect("the program fits the text");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2", "3"]);

    assert!(
        engine
            .unregister_resource("lib/m.rls")
            .expect("no reasoning is suspended")
    );
    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(rows(&mut engine, "q"), ["2", "3"]);

    let refused = one_error(
        engine
            .set_program(parse(&uses("other")))
            .expect_err("the module is not registered"),
    );
    assert_eq!(refused.code(), codes::NO_SUCH_MODULE);
}

/// An engine that reads no files finds a module only among what it was given,
/// and says which resource it looked for.
#[test]
fn an_engine_without_file_access_finds_no_module_file() {
    let source = format!("@use lib::m {{}} as m .\n{USES_M}");
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");

    let refused = one_error(
        engine
            .set_program(parse(&source))
            .expect_err("the module was not given"),
    );
    assert_eq!(refused.code(), codes::NO_SUCH_MODULE);
    assert!(
        refused
            .notes()
            .iter()
            .any(|note| note == "looked for `lib/m.rls`"),
        "{:?}",
        refused.notes()
    );

    // A resource that is no text cannot be a module.
    engine
        .register_resource("lib/m.rls", vec![0xff, 0xfe])
        .expect("the engine has no program");
    let refused = one_error(
        engine
            .set_program(parse(&source))
            .expect_err("the resource is not UTF-8"),
    );
    assert_eq!(refused.code(), codes::MODULE_UNREADABLE);
}

/// The relative resource of an import of a module is read next to the module:
/// from the resource registered under that path, which the error names if there is none.
#[test]
fn a_module_reads_its_imports_next_to_its_resource() {
    let source = "@use lib::data {} as d .\nq(?x) :- d::p(?x) .\n@output q .";
    let module =
        br#"@import p from csv { resource: "numbers.csv", format: (int) } . @output p ."#.to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("lib/data.rls", module)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");

    let refused = engine.reason().expect_err("the data was not given");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("lib/numbers.csv"));

    // A resource of that name beside the program is not the module's.
    engine
        .register_resource("numbers.csv", b"7\n".to_vec())
        .expect("the resource is registered");
    engine
        .reason()
        .expect_err("the data is not next to the module");

    engine
        .register_resource("lib/numbers.csv", b"1\n2\n".to_vec())
        .expect("the resource is registered");
    engine.reason().expect("the data is next to the module");
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);
}

/// A resource is found under the path of its file with every `..` step taken:
/// a module above the program's directory, and an import above its module's directory.
#[test]
fn a_registered_resource_is_found_across_steps_up() {
    let source = "@use super::lib::data {} as d .\nq(?x) :- d::p(?x) .\n@output q .";
    let module =
        br#"@import p from csv { resource: "../numbers.csv", format: (int) } . @output p ."#
            .to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("lib/data.rls", module)
        .expect("the engine has no program");
    engine
        .register_resource("numbers.csv", b"4\n".to_vec())
        .expect("the engine has no program");

    // The program lies in `app`, so `super::lib::data` is the file `lib/data.rls`.
    let file = engine
        .register_source("app/main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(program).expect("the module is found");
    engine.reason().expect("the data is found");
    assert_eq!(rows(&mut engine, "q"), ["4"]);
}

/// The name of a resource is the path of a file, so an import and a registration that write
/// one path in two ways name one resource.
#[test]
fn a_resource_is_found_under_any_writing_of_its_path() {
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    // The program imports `p.csv` and `r.csv`.
    engine
        .register_resource("./p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("data/../r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    engine.reason().expect("both resources are registered");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    assert_eq!(rows(&mut engine, "s"), ["5"]);

    // Registering the path in another writing replaces the bytes, which are read again.
    engine
        .register_resource("p.csv", b"2\n".to_vec())
        .expect("the resource is replaced");
    engine.reason().expect("the resource is read again");
    assert_eq!(rows(&mut engine, "q"), ["2"]);

    // An import may write the path with a step that leads nowhere, too.
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("p.csv", b"3\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "./p.csv", format: (int) } . @output p ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("the resource is registered");
    assert_eq!(rows(&mut engine, "p"), ["3"]);
}

/// The import of a module reads a resource that is registered after the program,
/// and reads it again once other bytes are registered.
#[test]
fn a_module_reads_a_resource_registered_after_the_program() {
    let source = "@use lib::data {} as d .\nq(?x) :- d::p(?x) .\n@output q .";
    let module =
        br#"@import p from csv { resource: "numbers.csv", format: (int) } . @output p ."#.to_vec();
    let mut engine = Engine::new();
    engine
        .register_resource("lib/data.rls", module)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");

    engine
        .register_resource("lib/numbers.csv", b"1\n2\n".to_vec())
        .expect("the resource is registered");
    engine.reason().expect("the data is registered");
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);

    engine
        .register_resource("lib/numbers.csv", b"3\n".to_vec())
        .expect("the resource is replaced");
    engine.reason().expect("the data is read again");
    assert_eq!(rows(&mut engine, "q"), ["3"]);
}

/// A file has one resource name, whichever file imports it:
/// a program in `app` and its module in `app/lib` both read the resource `app/p.csv`.
#[test]
fn a_program_and_its_module_read_one_file_as_one_resource() {
    let source = "@import p from csv { resource: \"p.csv\", format: (int) } .\n\
                  @use lib::data {} as d .\n\
                  q(?x) :- p(?x), d::p(?x) .\n\
                  @output q .";
    let module =
        br#"@import p from csv { resource: "../p.csv", format: (int) } . @output p ."#.to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("app/lib/data.rls", module)
        .expect("the engine has no program");
    engine
        .register_resource("app/p.csv", b"1\n2\n".to_vec())
        .expect("the engine has no program");

    let file = engine
        .register_source("app/main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(program).expect("the module is found");
    engine.reason().expect("both imports find the resource");
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);
}

/// A resource stands in for the file that an import reads,
/// so under an import directory its name is the path of the file in that directory.
#[test]
fn a_resource_under_an_import_directory_is_named_by_its_path_there() {
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .set_import_directory("data")
        .expect("the engine has no program");
    engine
        .register_resource("data/p.csv", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("data/r.csv", b"5\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(TWO_IMPORTS))
        .expect("the program is set");
    engine.reason().expect("both resources are registered");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    assert_eq!(rows(&mut engine, "s"), ["5"]);

    // In another directory the imports read other files, which no resource stands in for.
    engine
        .set_import_directory("other")
        .expect("the program takes the directory");
    let refused = engine.reason().expect_err("the resources lie in `data`");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("other/p.csv"));
}

/// A resource whose name ends as the name of a module file does is data to an import of it,
/// which reads it again once other bytes are registered.
#[test]
fn a_resource_named_as_a_module_file_is_read_again_as_data() {
    let mut engine = Engine::new();
    engine
        .register_resource("p.rls", b"1\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "p.rls", format: (int) } . @output p ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("the resource is registered");
    assert_eq!(rows(&mut engine, "p"), ["1"]);

    engine
        .register_resource("p.rls", b"2\n".to_vec())
        .expect("the resource is replaced");
    engine.reason().expect("the resource is read again");
    assert_eq!(rows(&mut engine, "p"), ["2"]);
}

/// A module file from a resource is one module under every writing of its path,
/// so its instances share its type names.
#[test]
fn a_module_from_a_resource_is_one_module_under_any_writing_of_its_path() {
    let source = "@use lib::lists { item: small } as a .\n\
                  @use super::app::lib::lists { item: large } as b .\n\
                  small(1) . large(2) .\n\
                  @declare kept(a::list) .\n\
                  kept(?l) :- b::built(?l) .\n\
                  @output kept .";
    let module = b"@type list = nil() | cons(int, list) .\n\
                   @input item(int) .\n\
                   @declare built(list) .\n\
                   built(nil()) .\n\
                   built(cons(?x, nil())) :- item(?x) .\n\
                   @output built ."
        .to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("app/lib/lists.rls", module)
        .expect("the engine has no program");

    let file = engine
        .register_source("app/main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine
        .set_program(program)
        .expect("both names are of one module");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "kept").len(), 2);
}

/// The empty resource stands for standard input, also in a module,
/// and the bytes registered under the empty name are read in its place.
#[test]
fn a_module_reads_the_bytes_registered_for_standard_input() {
    let source = "@use lib::data {} as d .\nq(?x) :- d::p(?x) .\n@output q .";
    let module = br#"@import p from csv { resource: "", format: (int) } . @output p ."#.to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("lib/data.rls", module)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");

    // Standard input is not read where no file is.
    let refused = engine.reason().expect_err("no bytes are registered");
    assert_eq!(refused.code(), codes::NO_SUCH_RESOURCE);
    assert_eq!(refused.field("resource"), Some("<stdin>"));

    engine
        .register_resource("", b"4\n".to_vec())
        .expect("the resource is registered");
    engine.reason().expect("the bytes are registered");
    assert_eq!(rows(&mut engine, "q"), ["4"]);
}

/// Forbidding file access leaves the engine's program with the modules that it read from
/// files, and governs what is read from then on:
/// an extension, which links the program again, finds a module only if it is registered.
#[test]
fn forbidding_file_access_governs_the_reads_that_follow() {
    let directory = TempDirectory::new();
    std::fs::create_dir(directory.path().join("lib")).expect("the temp directory is made");
    std::fs::write(directory.path().join("lib/m.rls"), "@output p . p(1) .")
        .expect("the temp file writes");
    let source = format!("@use lib::m {{}} as m .\n{USES_M}");
    let main = directory.path().join("main.rls");
    let name = main.to_str().expect("the temp path is UTF-8");

    let mut engine = Engine::new();
    let file = engine
        .register_source(name, &source)
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    engine.set_program(program).expect("the module is a file");

    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .keep_import_columns()
        .expect("a setting reads no module");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);

    let refused = one_error(extend(&mut engine, "r(1) .").expect_err("the module is only a file"));
    assert_eq!(refused.code(), codes::NO_SUCH_MODULE);

    // With the module registered, linking needs no file.
    let module = directory.path().join("lib/m.rls");
    engine
        .register_resource(
            module.to_str().expect("the temp path is UTF-8"),
            b"@output p . p(2) .".to_vec(),
        )
        .expect("no reasoning is suspended");
    extend(&mut engine, "r(1) .").expect("the module is registered");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2"]);
}
