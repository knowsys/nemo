//! One command line run, from the program files to the written exports.
//!
//! [Run::perform] runs the stages in order: setting up the engine and its observers,
//! parsing the program, setting it, settling the exports, reasoning, writing the results,
//! reporting, and tracing.
//! Each stage is a method of [Run], defined here or in the submodule for its concern.

mod document;
mod exports;
mod parameters;
mod print;
mod selection;
mod summary;
mod trace;

use std::{
    cell::Cell,
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use nemo::{
    codes::{UNKNOWN_PARAMETER, UNUSED_PARAMETER_VALUE},
    diagnostics::render::{Renderer, SourceTexts},
    engine::{Engine, ExportSpec, PredicateSelection},
    model::{Directive, Fact, Identifier, Program, SourceId, Statement},
    telemetry::{EngineEvent, EventSink, LogSink, Recorder},
};
use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::{
    arguments::{Arguments, Report},
    error::CliError,
    explain, logging,
    run::{parameters::Parameter, selection::Selection},
    stdout,
};

/// The exit code of a run that completed with warnings.
const WARNED: u8 = 3;

/// The wall-clock times of a run's stages.
#[derive(Debug, Clone, Copy)]
struct Times {
    /// The instant the run began, from which the total is measured.
    started: Instant,
    /// The time spent parsing the programs and supplying the parameters.
    parse: Duration,
    /// The time spent setting the program, which links it and stores its facts.
    program: Duration,
    /// The time spent reading the imports.
    read: Duration,
    /// The time spent reasoning to the fixpoint, apart from reading the imports.
    reason: Duration,
    /// The time spent writing the exports and printing the results.
    export: Duration,
    /// The time from the start of the run until the results were written.
    total: Duration,
    /// The time spent tracing and writing the trace, which follows the results.
    trace: Duration,
}

impl Times {
    /// Returns times that start now, with every stage at zero.
    fn start() -> Self {
        Self {
            started: Instant::now(),
            parse: Duration::ZERO,
            program: Duration::ZERO,
            read: Duration::ZERO,
            reason: Duration::ZERO,
            export: Duration::ZERO,
            total: Duration::ZERO,
            trace: Duration::ZERO,
        }
    }
}

/// The engine's telemetry sink in a run.
///
/// It passes each event to the `tracing` stream, which the log lines and `--events` read,
/// and to the recorder, if the run has one.
struct RunSink {
    /// The recorder of the report, if the run has one.
    recorder: Option<Arc<Recorder>>,
}

impl EventSink<EngineEvent> for RunSink {
    fn record(&self, event: &EngineEvent) {
        LogSink.record(event);
        if let Some(recorder) = &self.recorder {
            recorder.record(event);
        }
    }

    fn enabled(&self) -> bool {
        self.recorder.is_some() || LogSink.enabled()
    }
}

/// Returns the diagnostic for an output that would share standard output with the JSON report.
///
/// `claimant` names that output, as "the printed results".
fn stdout_conflict(claimant: &str) -> Diagnostic {
    CliError::StdoutConflict {
        claimant: claimant.to_owned(),
    }
    .diagnostic()
}

/// The errors with which a step of a run fails, of which there is at least one.
#[derive(Debug)]
struct Failure(Vec<Diagnostic>);

impl From<Diagnostic> for Failure {
    /// Returns the failure with one error.
    fn from(error: Diagnostic) -> Self {
        Self(vec![error])
    }
}

impl From<Vec<Diagnostic>> for Failure {
    /// Returns the failure with the given errors.
    fn from(errors: Vec<Diagnostic>) -> Self {
        Self(errors)
    }
}

/// One command line run, which reads the programs, reasons, writes the exports,
/// and reports what happened.
#[derive(Debug)]
pub(crate) struct Run<'a> {
    /// The command line arguments.
    arguments: &'a Arguments,
    /// The texts of the programs and their modules, against which diagnostics are shown.
    sources: SourceTexts,
    /// Whether a warning was reported, for the [exit code](Self::exit_code).
    warned: Cell<bool>,
    /// How many of the engine's reports have been shown.
    shown: Cell<usize>,
    /// Whether standard output and the error stream are both a terminal,
    /// so that the data and the reports of the run appear on one screen.
    one_screen: bool,
    /// The part that the run showed last where the reports appear, if it has shown any.
    ///
    /// Apart from [one screen](Self::one_screen), these are the reports alone.
    last: Cell<Option<Part>>,
}

/// A part of what a run shows.
///
/// Consecutive parts of different kinds are [set apart](Run::begin) by an empty line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// The warnings and errors, on the error stream.
    Diagnostics,
    /// The results that are printed or exported to standard output.
    Results,
    /// The summary, and the notes of the files that the run wrote, on the error stream.
    Summary,
    /// A trace on standard output.
    Trace,
}

impl Part {
    /// Returns whether the part is data on standard output,
    /// rather than a report on the error stream.
    fn is_data(self) -> bool {
        matches!(self, Part::Results | Part::Trace)
    }
}

impl<'a> Run<'a> {
    /// Creates a run of the given arguments.
    pub(crate) fn new(arguments: &'a Arguments) -> Self {
        Self {
            arguments,
            sources: SourceTexts::new(),
            warned: Cell::new(false),
            shown: Cell::new(0),
            one_screen: stdout::shares_terminal(),
            last: Cell::new(None),
        }
    }

    /// Performs the run, shows its errors if it fails, and returns the process exit code.
    pub(crate) fn execute(mut self) -> ExitCode {
        match self.perform() {
            Ok(code) => code,
            Err(Failure(errors)) => {
                for error in &errors {
                    self.show(error);
                }
                ExitCode::FAILURE
            }
        }
    }

    /// Performs the stages of the run in order, and returns the exit code.
    ///
    /// It returns the errors of a stage that it cannot recover from.
    /// A program that fails to parse is not returned as an error.
    /// Its diagnostics are shown, and the exit code is a failure.
    fn perform(&mut self) -> Result<ExitCode, Failure> {
        if let Some(code) = &self.arguments.explain {
            // With `--explain`, explaining the code is all that the run does.
            explain::print(code)?;
            return Ok(ExitCode::SUCCESS);
        }
        let mut times = Times::start();
        let mut engine = self.engine()?;
        let level = self.arguments.reporting();
        self.reserve_stdout(level)?;
        // A trace file that exists, a text that is not a fact, or a query that cannot be read
        // fails the run here rather than after the work.
        self.vacant_trace_file()?;
        let traced = self.traced()?;
        // A query can select the facts of the predicate it starts at by entry id,
        // which needs every fact of it kept.
        let roots = traced.roots();
        if !roots.is_empty() {
            engine.keep_predicates(PredicateSelection::Named(roots))?;
        }
        let recorder = self.observe(&mut engine, level)?;

        let Some((program, parameters)) = self.program(&mut engine, &mut times)? else {
            return Ok(ExitCode::FAILURE);
        };
        self.set(
            &mut engine,
            program,
            &parameters,
            &traced.facts,
            &mut times,
            recorder.as_deref(),
        )?;
        // The engine knows the program's predicates,
        // so a fact that does not fit them fails the run before reasoning.
        engine.check_traceable(&traced.facts)?;
        self.exports(&engine, level)?;
        self.reason(&mut engine, &mut times)?;
        // The run read the imports that give some predicates their number of arguments,
        // so the exports and traced facts of those predicates are settled now.
        engine.check_traceable(&traced.facts)?;
        let specifications = self.exports(&engine, level)?;
        self.write(&mut engine, &specifications, &mut times)?;

        // The summary describes the run up to here.
        // A trace answers a question about the results, so it is shown below the summary,
        // and only its time and the JSON report, which contains that time, follow it.
        self.summarize(&engine, &specifications, times, recorder.as_deref());
        let start = Instant::now();
        self.trace(&mut engine, traced)?;
        times.trace = start.elapsed();
        self.trace_time(level, times);

        if level == Report::Json {
            let recorder = recorder
                .as_deref()
                .expect("the JSON report implies recording");
            self.document(&engine, times, recorder)?;
        }
        Ok(self.exit_code())
    }

    /// Creates the engine with the settings of the arguments.
    ///
    /// These are the number of worker threads, the import directory, the module roots,
    /// whether imports keep the columns that no rule reads, which they do if the run traces,
    /// and the predicates that `--export` and `--print` select by role,
    /// which the engine is told to keep.
    /// Returns an error for a module root that is not written as `name=directory` with a
    /// nonempty name, or whose name the engine rejects.
    fn engine(&self) -> Result<Engine, Failure> {
        if let Some(threads) = self.arguments.threads {
            // The thread count is read by the first parallel phase, and none runs before the
            // engine is created.
            let applied = nemo_physical::parallel::Workers::set(threads as usize);
            debug_assert!(applied, "the thread count is set before any parallel phase");
        }
        let mut engine = Engine::new();
        if let Some(directory) = &self.arguments.import_dir {
            engine.set_import_directory(directory)?;
        }
        for setting in &self.arguments.module_root {
            let Some((name, directory)) = setting
                .split_once('=')
                .filter(|(name, _)| !name.trim().is_empty())
            else {
                return Err(CliError::InvalidModuleRoot {
                    setting: setting.clone(),
                }
                .diagnostic()
                .into());
            };
            engine.register_module_root(name.trim(), directory)?;
        }
        if self.arguments.traces() {
            // A trace names facts by all their columns, so the imports keep the columns
            // that no rule reads.
            engine.keep_import_columns()?;
        }
        // A selection by role writes or prints every fact of the predicates it selects,
        // so the engine keeps all of them, as it keeps those of the outputs.
        let modes = [Some(self.arguments.export), self.arguments.printing()];
        for mode in modes.into_iter().flatten() {
            if let Some(selection) = Selection::of(mode).kept() {
                engine.keep_predicates(selection)?;
            }
        }
        Ok(engine)
    }

    /// Returns an error if the report level is JSON and the printed results or a trace would
    /// also be written to standard output.
    ///
    /// It runs before any work is done.
    /// An export to standard output is checked once the exports are known,
    /// in [exports](Self::exports).
    fn reserve_stdout(&self, level: Report) -> Result<(), Diagnostic> {
        if level != Report::Json {
            return Ok(());
        }
        // The JSON document needs standard output to itself, since anything else written
        // there would make both unreadable.
        if self.arguments.printing().is_some() {
            return Err(stdout_conflict("the printed results")
                .with_hint("pass only one of `--print` and `--report json`"));
        }
        if self.arguments.traces_to_stdout() {
            return Err(stdout_conflict("the trace")
                .with_hint("write the trace to a file with `--trace-output`"));
        }
        Ok(())
    }

    /// Installs the run's `tracing` subscriber and the engine's telemetry sink,
    /// and returns a recorder of the telemetry if the report needs one.
    ///
    /// The subscriber receives both the log lines and the engine's telemetry,
    /// as [logging::install] describes.
    fn observe(
        &self,
        engine: &mut Engine,
        level: Report,
    ) -> Result<Option<Arc<Recorder>>, Diagnostic> {
        let recorder = level.observes().then(|| Arc::new(Recorder::new()));
        logging::install(self.arguments)?;
        engine.set_telemetry(Arc::new(RunSink {
            recorder: recorder.clone(),
        }));
        Ok(recorder)
    }

    /// Reads and parses the programs into one program, and gives the engine the `--param`
    /// values.
    ///
    /// Returns the program with the `--param` settings,
    /// or `None` if a program failed to parse, after showing its diagnostics.
    /// Fails with the errors of every `--param` setting that is malformed or that the engine
    /// refuses.
    fn program(
        &mut self,
        engine: &mut Engine,
        times: &mut Times,
    ) -> Result<Option<(Program, Vec<Parameter>)>, Failure> {
        // The engine assigns the source ids, since it also reads files that the command line
        // does not name: the modules that a program uses. Registering every text through
        // the engine before parsing gives all files one numbering.
        let mut programs = Vec::with_capacity(self.arguments.programs.len());
        for path in &self.arguments.programs {
            let file = engine.register_source_file(path).map_err(|problem| {
                if Arguments::is_option_value(path) {
                    problem.with_hint("write an option's value with `=`, as `-P=idb`")
                } else {
                    problem
                }
            })?;
            programs.push(file);
        }
        let mut parameters = Vec::with_capacity(self.arguments.param.len());
        let mut malformed = Vec::new();
        for setting in &self.arguments.param {
            match self.parameter(engine, setting) {
                Ok(parameter) => parameters.push(parameter),
                Err(problem) => malformed.push(problem),
            }
        }
        if !malformed.is_empty() {
            return Err(malformed.into());
        }
        self.sources.mirror(engine.sources());

        let start = Instant::now();
        let Some(program) = self.parse(engine, &programs) else {
            return Ok(None);
        };
        self.supply_all(engine, &parameters)?;
        times.parse = start.elapsed();
        Ok(Some((program, parameters)))
    }

    /// Parses the programs into one program and shows their diagnostics,
    /// or returns `None` if any of them failed to parse.
    fn parse(&self, engine: &Engine, programs: &[SourceId]) -> Option<Program> {
        let mut statements = Vec::new();
        let mut failed = false;
        for &file in programs {
            let (program, diagnostics) = engine.parse_source(file);
            for diagnostic in &diagnostics {
                self.show(diagnostic);
                failed |= diagnostic.severity() == Severity::Error;
            }
            statements.extend(program.statements);
        }
        (!failed).then(|| Program::new(statements))
    }

    /// Sets the program: links its modules and stores its facts.
    ///
    /// The engine's reports are shown before the errors are returned,
    /// so that a failed stage still shows the warnings that came before the failure.
    /// A `--param` setting for a parameter that the program does not declare fails the run:
    /// the engine sets such a program with a warning, and refuses the value once the program
    /// is set, so each of the `parameters` is given again then,
    /// and the run fails with the errors of every setting that is refused.
    /// Each `@input` of a program that is set gets a warning,
    /// since a run gives no rows to it.
    /// The recorder, if there is one, receives the texts of the compiled program's rules.
    /// The predicates of the `traced` facts keep every fact, as outputs do,
    /// so that the trace finds the facts that the program derives for them.
    fn set(
        &mut self,
        engine: &mut Engine,
        program: Program,
        parameters: &[Parameter],
        traced: &[Fact],
        times: &mut Times,
        recorder: Option<&Recorder>,
    ) -> Result<(), Failure> {
        let start = Instant::now();
        let inputs = unsupplied_inputs(&program);
        let predicates: Vec<String> = traced
            .iter()
            .filter_map(|fact| match &fact.predicate {
                // A module's predicate is kept by its path, its name in the linked program.
                // An `alias::name` that stands for a predicate with another name,
                // as an input that the `@use` binds does, keeps nothing.
                path @ Identifier::Qualified { .. } => Some(path.to_string()),
                name => program.resolve(name),
            })
            .collect();
        let set = if predicates.is_empty() {
            Ok(())
        } else {
            engine.keep_predicates(PredicateSelection::Named(predicates))
        }
        .and_then(|()| engine.set_program(program))
        .and_then(|()| self.supply_all(engine, parameters));
        times.program = start.elapsed();
        // Linking reads the program's modules, so their sources are copied before any
        // diagnostic is shown against them.
        self.sources.mirror(engine.sources());
        // The error for a setting says what the engine's warning about its value says.
        let refused = matches!(
            &set,
            Err(errors) if errors.iter().any(|error| error.code() == UNKNOWN_PARAMETER)
        );
        self.reports_where(engine, |report| {
            !(refused && report.code() == UNUSED_PARAMETER_VALUE)
        });
        set?;
        for input in &inputs {
            self.show(input);
        }
        if let Some(recorder) = recorder {
            recorder.set_rules(engine.compiled_rules());
        }
        Ok(())
    }

    /// Reads the imports and reasons to the fixpoint, and shows the engine's reports,
    /// such as the warnings about the derivations that rule evaluation dropped.
    ///
    /// The engine's client fetches the remote data that reasoning needs.
    fn reason(&self, engine: &mut Engine, times: &mut Times) -> Result<(), Diagnostic> {
        let start = Instant::now();
        let reasoned = engine.reason();
        times.read = Duration::from_nanos(engine.statistics().read);
        times.reason = start.elapsed().saturating_sub(times.read);
        self.reports(engine);
        reasoned
    }

    /// Writes the results: the exports that `specifications` describe,
    /// and then, if the run prints, the printed facts.
    fn write(
        &self,
        engine: &mut Engine,
        specifications: &[ExportSpec],
        times: &mut Times,
    ) -> Result<(), Diagnostic> {
        let start = Instant::now();
        if specifications.iter().any(ExportSpec::is_stdout) {
            self.begin(Part::Results);
        }
        let written = engine
            .export_only(&self.arguments.export_dir, specifications)
            .and_then(|()| match self.arguments.printing() {
                Some(mode) => self.print(engine, mode),
                None => Ok(()),
            });
        times.export = start.elapsed();
        times.total = times.started.elapsed();
        self.reports(engine);
        written
    }

    /// Begins a part of what the run shows.
    ///
    /// If the part shown before it is of another kind,
    /// an empty line on the error stream sets the two apart.
    /// Standard output never gets the line, since its text is data.
    /// So data is set apart only where it appears on one screen with the reports.
    /// Elsewhere, the reports are set apart from each other, as if there were no data.
    fn begin(&self, part: Part) {
        if part.is_data() && !self.one_screen {
            return;
        }

        let before = self.last.replace(Some(part));
        if before.is_some_and(|before| before != part) {
            eprintln!();
        }
    }

    /// Shows the engine's reports that have not been shown yet.
    fn reports(&self, engine: &Engine) {
        self.reports_where(engine, |_| true);
    }

    /// Shows the engine's reports that have not been shown yet and that `shown` selects.
    /// The others count as shown.
    fn reports_where(&self, engine: &Engine, shown: impl Fn(&Diagnostic) -> bool) {
        let reports = engine.reports();
        for report in &reports[self.shown.get().min(reports.len())..] {
            if shown(report) {
                self.show(report);
            }
        }
        self.shown.set(reports.len());
    }

    /// Writes a diagnostic to the error stream, and notes a warning for the exit code.
    ///
    /// A warning is noted even with `--no-warnings`, which only keeps it from being written.
    fn show(&self, diagnostic: &Diagnostic) {
        if diagnostic.severity() == Severity::Warning {
            self.warned.set(true);
            if self.arguments.no_warnings {
                return;
            }
        }
        self.begin(Part::Diagnostics);
        let diagnostic = parameters::with_option_hint(diagnostic);
        eprint!("{}", Renderer::new(&self.sources).show(&diagnostic));
    }

    /// Returns the exit code of a completed run:
    /// 3 if a warning was reported without `--no-warnings`, and 0 otherwise.
    fn exit_code(&self) -> ExitCode {
        if self.warned.get() && !self.arguments.no_warnings {
            ExitCode::from(WARNED)
        } else {
            ExitCode::SUCCESS
        }
    }
}

/// Returns a warning for each `@input` of a linked program, which only the program's own file
/// declares, since linking removes those of its modules.
fn unsupplied_inputs(program: &Program) -> Vec<Diagnostic> {
    program
        .statements
        .iter()
        .filter_map(|statement| match statement {
            Statement::Directive(Directive::Input(input)) => Some(
                CliError::InputUnsupplied {
                    predicate: input.predicate.to_string(),
                }
                .at(input.span),
            ),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use nemo::telemetry::TARGET;
    use tracing_subscriber::{
        filter::{LevelFilter, Targets},
        layer::SubscriberExt,
    };

    use super::*;

    /// The run's sink asks for events when the recorder or a subscriber of the telemetry target
    /// takes them, and only then.
    ///
    /// The case without a subscriber comes first, since `tracing` caches the interest of a
    /// callsite per process, across all live dispatchers.
    #[test]
    fn the_run_sink_is_enabled_for_a_consumer_only() {
        let alone = RunSink { recorder: None };
        let recording = RunSink {
            recorder: Some(Arc::new(Recorder::new())),
        };
        assert!(!alone.enabled(), "nothing takes the events");
        assert!(recording.enabled(), "the recorder takes the events");

        let listening = tracing_subscriber::registry()
            .with(Targets::new().with_target(TARGET, LevelFilter::TRACE));
        tracing::subscriber::with_default(listening, || {
            assert!(alone.enabled(), "the subscriber takes the events");
        });
    }
}
