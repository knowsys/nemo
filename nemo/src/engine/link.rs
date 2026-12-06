//! Linking: instantiating the modules that a program uses, into the program the engine loads.
//!
//! A *linked* program has no `@use` directive and no module-qualified name,
//! and the loading methods accept only linked programs.
//! Linking is not a rewrite that tracing reverses:
//! diagnostics and traces show the linked program, instance names included.
//! Each instance of a module file is registered as a source of its own,
//! which records the `@use` that created it,
//! so that diagnostics and traces can name the instance a statement belongs to.
//!
//! Any file is a module.
//! Its `@input` directives name the predicates that the using program binds,
//! its `@parameter` directives the values, and its `@output` directives the predicates it
//! offers.
//! Instantiating it with `@use lib::tc { edge: link, $x: 5 } as alias .`
//! copies its statements into the using program,
//! and renames every name it owns to belong to *that instantiation*:
//! `alias::name` for the names it offers, and the same prefix for the names it keeps to
//! itself.
//! Inputs are the exception:
//! they become the predicates of the using program they are bound to (here `link`),
//! which is how data reaches a module.
//! A value binding gives the named parameter its value, overriding a default.
//!
//! Copying has two consequences.
//! A module used twice is two independent copies,
//! so `t::reach` and `u::reach` are different predicates over different data.
//! And a name that a module does not offer cannot be referred to,
//! *provided* that no other name resolves to what it was renamed to
//! (see [forbid_owned_name]).
//!
//! Names are resolved *in the file they are written in*:
//! a module's `@base` and `@prefix` declarations apply to the module only,
//! and never reach the program that uses it.
//! The same holds for its parameters and for the files it reads:
//! a `@use` and an `@import` in a module are resolved against the module's directory
//! ([location] describes how a `@use` names its module).

mod files;
mod instances;
mod location;
mod module;
mod renaming;
mod sources;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_physical::diagnostics::Diagnostic;

use self::{
    files::anchor_import_resources,
    instances::{InstanceInterface, InstancesByAlias},
    location::Location,
    module::InstantiatedModule,
    renaming::InstanceRenaming,
};
pub(in crate::engine) use self::{files::directory_of, sources::ModuleSources};

use crate::{
    analysis::NameScope,
    diagnostics::ModuleError,
    engine::{Engine, reports::Reports, sources::Sources},
    model::{
        Directive, FileId, Identifier, IdentifierRenaming, IdentifierRole, Program, Span,
        Statement, UseDirective,
    },
};

/// What separates the alias of a `@use` from a name of the instance that it makes,
/// as in `alias::name`.
const INSTANCE_SEPARATOR: &str = "::";

/// Returns whether a parameter of a linked program belongs to a module instance,
/// and not to the program itself.
///
/// Linking names an instance's parameter `alias::name`,
/// which no program can write as the name of a parameter.
pub(in crate::engine) fn is_instance_parameter(name: &str) -> bool {
    name.contains(INSTANCE_SEPARATOR)
}

/// How deep a chain of nested module instantiations may go.
///
/// Without a bound, a deep chain of files would overflow the stack
/// instead of producing a diagnostic.
const MAX_DEPTH: usize = 64;

/// How many instantiations one program may expand into.
///
/// Instantiating is copying, so if each module of a chain uses the next one twice,
/// the number of copies doubles per level. The bound turns an expansion that would
/// never finish into a diagnostic.
const MAX_INSTANTIATIONS: usize = 512;

impl Engine {
    /// Instantiates a program's modules and resolves its module-qualified names
    /// (see [link](Engine::link)).
    pub(in crate::engine) fn link_program(
        &mut self,
        program: Program,
    ) -> Result<Program, Diagnostic> {
        // The module files must get file ids apart from the program's,
        // whose text need not be registered.
        self.sources.reserve_files(&program);

        Linker {
            sources: &mut self.sources,
            reports: &mut self.reports,
            roots: &self.settings.modules.roots,
            texts: self.settings.modules.texts(),
            files: HashMap::new(),
            reported: HashSet::new(),
            count: 0,
        }
        .link(program)
    }
}

/// One linking of a program: the sources that module files are registered in,
/// the reports that collect its warnings, and the state that its instantiations share.
struct Linker<'a> {
    /// The engine's sources, in which the module files and their instances are registered.
    sources: &'a mut Sources,
    /// The engine's reports, which collect the warnings.
    reports: &'a mut Reports,
    /// The module roots by name, with their directories.
    roots: &'a HashMap<String, PathBuf>,
    /// The registered module texts by location, read instead of the files.
    texts: HashMap<Location, Arc<str>>,
    /// The module files read so far, by the name they are registered under.
    files: HashMap<String, FileId>,
    /// The module files whose warnings were reported.
    ///
    /// A module used twice is parsed and instantiated once per instance,
    /// but its warnings are reported once.
    reported: HashSet<FileId>,
    /// How many instantiations have been expanded so far.
    count: usize,
}

impl Linker<'_> {
    /// Returns the directory of the program file containing a `@use` at the given span,
    /// or the working directory for a program without a file.
    fn directory(&self, span: Option<Span>) -> PathBuf {
        match span.and_then(|span| self.sources.file_name(span.file)) {
            Some(name) => directory_of(Path::new(name)),
            None => PathBuf::from("."),
        }
    }

    /// Links a program (see [link](Engine::link)).
    fn link(mut self, program: Program) -> Result<Program, Diagnostic> {
        // A program without a `@use` instantiates nothing, and is returned
        // without being walked. A qualified name in it belongs to no
        // instantiation, and translation reports it.
        let is_use =
            |statement: &Statement| matches!(statement, Statement::Directive(Directive::Use(_)));
        if !program.statements.iter().any(is_use) {
            return Ok(program);
        }

        // The program's own scope, which resolves its names. The ownership
        // check is made on resolved names, since a prefix or a base can turn
        // a name that does not look like `alias::…` into one.
        let scope = NameScope::of(&program.statements);
        let aliases: Vec<String> = program
            .statements
            .iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Use(directive)) => Some(directive.alias.clone()),
                _ => None,
            })
            .collect();

        // Instantiate first, so every alias is known before the
        // statements that reference it are rewritten. Each statement
        // notes whether the program wrote it itself.
        let mut instances = InstancesByAlias::default();
        let mut linked: Vec<(Statement, bool)> = Vec::with_capacity(program.statements.len());
        for statement in program.statements {
            let Statement::Directive(Directive::Use(directive)) = statement else {
                linked.push((statement, true));
                continue;
            };

            // A predicate a `@use` binds is a name of the using program,
            // and is checked like any other name it writes.
            for (_, actual) in &directive.bindings {
                if !matches!(actual, Identifier::Qualified { .. }) {
                    forbid_owned_name(actual, &scope, &aliases, directive.span)?;
                }
            }

            let program = self.directory(directive.span);
            let mut chain = Vec::new();
            let (statements, instance) = self.instantiate(
                &directive,
                &directive,
                &Location::program(),
                &program,
                "",
                &mut chain,
            )?;
            instances.add(&directive, instance)?;
            linked.extend(statements.into_iter().map(|statement| (statement, false)));
        }

        // Every remaining `alias::name` is resolved here, including one in
        // an instantiation's statements because a `@use` *bound* an input
        // to it, whose meaning nothing before this point could know. Only
        // the names that the program wrote itself are checked against what
        // the instantiations own, since the statements copied from modules
        // consist of exactly the owned names.
        let mut statements = Vec::with_capacity(linked.len());
        for (mut statement, written_here) in linked {
            let mut resolve = |identifier: &Identifier,
                               role: IdentifierRole,
                               span: Option<Span>|
             -> Result<Option<Identifier>, Diagnostic> {
                match identifier {
                    Identifier::Qualified { module, name } => {
                        instances.resolve(module, name, span).map(Some)
                    }
                    other => {
                        if written_here && role == IdentifierRole::Predicate {
                            forbid_owned_name(other, &scope, &aliases, span)?;
                        }

                        Ok(None)
                    }
                }
            };
            statement.rename_identifiers(&mut resolve)?;
            statements.push(statement);
        }

        Ok(Program {
            statements,
            span: program.span,
        })
    }
}

/// Returns an error if a predicate *resolves* to a name that an instantiation owns,
/// which is a name that begins with `alias::` for one of the `aliases` in scope.
///
/// A module's privacy rests on this check alone,
/// since the renamed names live in the same namespace as every other name.
/// The check is made on the resolved name,
/// since a program can write a name of that namespace in several ways:
/// as `<t::secret>`, as `t:secret` after a `@prefix t: <t::>`,
/// or as a bare name in a file with a `@base <t::>`.
///
/// A name that does not resolve is left to translation, which reports
/// the undeclared prefix that made it unresolvable.
fn forbid_owned_name(
    predicate: &Identifier,
    scope: &NameScope,
    aliases: &[String],
    span: Option<Span>,
) -> Result<(), Diagnostic> {
    let Ok(resolved) = scope.resolve(predicate, span) else {
        return Ok(());
    };

    for alias in aliases {
        if resolved.starts_with(&format!("{alias}{INSTANCE_SEPARATOR}")) {
            let mut problem = ModuleError::OwnedName {
                name: resolved.clone(),
                alias: alias.clone(),
            }
            .at(span);
            if !matches!(predicate, Identifier::Iri(iri) if *iri == resolved) {
                problem = problem.with_note(format!("`{predicate}` resolves to `{resolved}`"));
            }

            return Err(problem);
        }
    }

    Ok(())
}

impl Linker<'_> {
    /// Counts one more instantiation, of the module file at `canonical` by the given `@use`.
    ///
    /// `chain` lists the files being instantiated.
    /// Returns an error for a file already being instantiated (a cycle),
    /// a chain deeper than [MAX_DEPTH], and more instantiations than [MAX_INSTANTIATIONS].
    fn enter(
        &mut self,
        directive: &UseDirective,
        canonical: &Path,
        chain: &[PathBuf],
    ) -> Result<(), Diagnostic> {
        if chain.iter().any(|file| file == canonical) {
            return Err(ModuleError::UsedInCycle {
                module: directive.module.to_string(),
            }
            .at(directive.span));
        }
        if chain.len() >= MAX_DEPTH {
            return Err(ModuleError::TooDeep { limit: MAX_DEPTH }.at(directive.span));
        }

        self.count += 1;
        if self.count > MAX_INSTANTIATIONS {
            return Err(ModuleError::TooManyInstantiations {
                limit: MAX_INSTANTIATIONS,
            }
            .at(directive.span));
        }

        Ok(())
    }
}

impl Linker<'_> {
    /// Instantiates one `@use`, and returns the statements it contributes
    /// and the instance that a reference is resolved against.
    ///
    /// `directive` is the `@use` with its bindings renamed for the using
    /// program or module, and `written` the same `@use` as written, which
    /// the instance's source records.
    /// `from` is the location of the directory of the file that contains the `@use`,
    /// and `program` the directory of the program that contains the outermost `@use`.
    /// `namespace` is the prefix of the using program's or module's own names,
    /// so that the names of a module used inside a module carry the whole path of aliases.
    /// `chain` lists the files being instantiated, so that a cycle is an error rather than
    /// a hang.
    fn instantiate(
        &mut self,
        directive: &UseDirective,
        written: &UseDirective,
        from: &Location,
        program: &Path,
        namespace: &str,
        chain: &mut Vec<PathBuf>,
    ) -> Result<(Vec<Statement>, InstanceInterface), Diagnostic> {
        let location = self.locate(directive, from, program)?;
        let tree = location.tree(program, self.roots);
        let path = location.file(tree);
        let canonical = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        self.enter(directive, &canonical, chain)?;
        let file = self.read(&location, tree, directive)?;
        let instance = self.sources.add_instance(file, written.clone());

        // A module used twice reports only once the names it offers but never writes.
        let first = !self.reported.contains(&file);
        let statements = self.parse(file, instance)?;
        let module = InstantiatedModule::new(location, path, statements, directive, namespace)?;
        let public = module.public()?;

        // A module's own `@use`s are resolved against *its* directory, and
        // their instances nest inside this one.
        chain.push(canonical);
        let nested = self.expand_nested(&module, program, chain);
        chain.pop();
        let (nested, mut expanded) = nested?;

        let mut renaming = InstanceRenaming::new(&module, &nested);
        expanded.extend(module.own_statements(&mut renaming)?);
        module.parameters(&mut expanded, directive)?;
        if first && let Some(warning) = module.unwritten_names(directive, &public) {
            self.reports.add(warning, self.sources);
        }

        Ok((
            expanded,
            InstanceInterface {
                public,
                span: directive.span,
            },
        ))
    }

    /// Instantiates the `@use`s a module contains, nested inside this
    /// instantiation.
    ///
    /// Returns the nested instantiations and the statements they contribute.
    fn expand_nested(
        &mut self,
        module: &InstantiatedModule,
        program: &Path,
        chain: &mut Vec<PathBuf>,
    ) -> Result<(InstancesByAlias, Vec<Statement>), Diagnostic> {
        // Every alias the module declares, so that a reference to an alias
        // of a later `@use` gets its own diagnostic.
        let declared: Vec<&str> = module
            .statements
            .iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Use(inner)) => Some(inner.alias.as_str()),
                _ => None,
            })
            .collect();

        let mut nested = InstancesByAlias::default();
        let mut expanded = Vec::new();
        for statement in &module.statements {
            let Statement::Directive(Directive::Use(written)) = statement else {
                continue;
            };

            // The predicates this module binds are named in *its* scope:
            // one of its inputs, or one of its own predicates.
            // Renaming the bound predicates first is what passes data
            // through a chain of modules.
            let mut inner = written.clone();
            let mut renaming = InstanceRenaming::new(module, &nested);
            for (_, actual) in &mut inner.bindings {
                match renaming.identifier(actual, IdentifierRole::Predicate, inner.span) {
                    Ok(Some(renamed)) => *actual = renamed,
                    Ok(None) => {}
                    Err(problem) => {
                        return Err(later_alias(problem, actual, &declared, &nested, inner.span));
                    }
                }
            }

            // The values it passes on are its own too: its constants
            // resolve here, and a `$parameter` of this module is passed on
            // under its renamed name.
            for (_, value) in &mut inner.values {
                value.rename_identifiers(&mut renaming)?;
            }

            let (inner_statements, inner_instance) = self.instantiate(
                &inner,
                written,
                &module.location.directory(),
                program,
                &module.namespace,
                chain,
            )?;
            nested.add(&inner, inner_instance)?;
            expanded.extend(inner_statements);
        }

        Ok((nested, expanded))
    }
}

/// Returns the diagnostic for an unresolved `alias::name` bound in a `@use`:
/// the given problem, or, if a later `@use` of the module declares the alias,
/// an error saying so.
fn later_alias(
    problem: Diagnostic,
    actual: &Identifier,
    declared: &[&str],
    nested: &InstancesByAlias,
    span: Option<Span>,
) -> Diagnostic {
    let Identifier::Qualified { module, .. } = actual else {
        return problem;
    };
    if nested.by_alias.contains_key(module) || !declared.contains(&module.as_str()) {
        return problem;
    }

    ModuleError::UsedBelow {
        module: module.to_owned(),
    }
    .at(span)
}
