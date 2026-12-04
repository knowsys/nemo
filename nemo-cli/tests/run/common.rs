//! What the tests share: a directory of each test's own, runs of the binary inside it, and the
//! program the selection tests run.

use std::{
    fs,
    ops::Deref,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

/// What one run produced.
#[derive(Debug)]
pub(crate) struct Outcome {
    /// The exit code, absent if a signal ended the run.
    pub(crate) status: Option<i32>,
    /// What the run reported on the standard output.
    pub(crate) stdout: String,
    /// What the run reported on the error stream.
    pub(crate) stderr: String,
}

/// A directory of one test's own, removed again when the test ends, however it ends.
pub(crate) struct Workspace(PathBuf);

impl Deref for Workspace {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A directory of this test's own, emptied if an earlier run left one.
pub(crate) fn workspace(name: &str) -> Workspace {
    let path = std::env::temp_dir().join(format!("nemo-cli-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("the temporary directory is creatable");
    Workspace(path)
}

/// Writes a file into a workspace.
pub(crate) fn write(directory: &Path, name: &str, content: &str) {
    fs::write(directory.join(name), content).expect("the workspace is writable");
}

/// Runs the binary inside a workspace, without colours so the reported
/// text is what the assertions compare.
pub(crate) fn run(directory: &Path, arguments: &[&str]) -> Outcome {
    run_with_stdin(directory, arguments, "")
}

/// The command every run starts from.
///
/// The binary inherits the environment, so `NMO_LOG` selects what it logs to the error stream.
/// The tests quote that stream where an assertion fails, so a failure shows the log.
/// A run passes `--log warn` where a log line would break its assertions.
pub(crate) fn command(directory: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nmo"));
    command
        .args(arguments)
        .env("NO_COLOR", "1")
        .current_dir(directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Runs the binary with the given text on its standard input.
pub(crate) fn run_with_stdin(directory: &Path, arguments: &[&str], stdin: &str) -> Outcome {
    use std::io::Write;

    let mut child = command(directory, arguments)
        .stdin(Stdio::piped())
        .spawn()
        .expect("the binary runs");
    child
        .stdin
        .take()
        .expect("stdin is piped")
        .write_all(stdin.as_bytes())
        .expect("stdin accepts the text");
    outcome(child.wait_with_output().expect("the binary finishes"))
}

/// Runs the binary with `NMO_LOG` set to the given filter, or without the variable.
pub(crate) fn run_with_log_variable(
    directory: &Path,
    arguments: &[&str],
    filter: Option<&str>,
) -> Outcome {
    let mut command = command(directory, arguments);
    match filter {
        Some(filter) => command.env("NMO_LOG", filter),
        None => command.env_remove("NMO_LOG"),
    };
    outcome(
        command
            .stdin(Stdio::null())
            .output()
            .expect("the binary runs"),
    )
}

/// Returns what a finished run produced.
fn outcome(output: Output) -> Outcome {
    Outcome {
        status: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// Runs the binary inside a workspace with standard output and the error stream writing
/// into one file, and returns what they wrote, in the order in which they wrote it.
///
/// This is what a terminal shows of the run.
/// Panics unless the run succeeds.
pub(crate) fn run_on_one_stream(directory: &Path, arguments: &[&str]) -> String {
    let path = directory.join("streams.txt");
    let file = fs::File::create(&path).expect("the workspace is writable");
    let status = command(directory, arguments)
        .stdout(file.try_clone().expect("the file's handle is duplicable"))
        .stderr(file)
        .status()
        .expect("the binary runs");
    let shown = fs::read_to_string(&path).expect("the streams are readable");
    assert!(status.success(), "{shown}");

    shown
}

/// A program of facts and rules: `reach` holds of the paths along `edge`,
/// and a fact and a rule give `both` its facts.
pub(crate) const REACH: &str = "edge(1, 2) . edge(2, 3) .\n\
    reach(?x, ?y) :- edge(?x, ?y) .\n\
    reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .\n\
    both(0) .\n\
    both(?x) :- edge(?x, _) .\n";

/// Writes `program.rls`, a program with a predicate of every role followed by `extra`,
/// and the files that its imports read, into a workspace.
///
/// It is [REACH] with `edge` imported, so extensional, and `both` imported beside its rule,
/// so both extensional and intensional, while only rules give `reach` facts.
pub(crate) fn write_roles(directory: &Path, extra: &str) {
    write(directory, "edge.csv", "1,2\n2,3\n");
    write(directory, "both.csv", "0\n");
    let program = "@import edge from csv { resource = \"edge.csv\" } .\n\
        reach(?x, ?y) :- edge(?x, ?y) .\n\
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .\n\
        @import both from csv { resource = \"both.csv\" } .\n\
        both(?x) :- edge(?x, _) .\n";
    write(directory, "program.rls", &format!("{program}{extra}"));
}
