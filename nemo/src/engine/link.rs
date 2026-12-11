//! Linking: instantiating the modules that a program uses, into the program the engine holds.
//!
//! A *linked* program has no `@use` directive and no module-qualified name.
//! The program methods and the check link their programs before anything else.
//! Linking is not a rewrite that tracing reverses:
//! diagnostics and traces show the linked program, instance names included.
//! A problem with one `@use`, one statement or one block of the program is reported,
//! and linking goes on without it,
//! so that one such problem does not hide the other problems of the program.
//! A predicate that a `@use` that does not link leaves unknown may have any facts,
//! so the statements that read it are checked, and none of them reports the problem again.
//!
//! In an [incomplete](Program::incomplete) program, a `@use`, a block or a statement of a
//! block may be what did not parse.
//! So a `@use` of a block of the program does not link, and has no problem of its own.
//! An alias that no `@use` has is read as that of a `@use` that does not link.
//! A module that is found nowhere is not reported if its name may be that of a block
//! (see [find](Linker::find)).
//!
//! A copy of a module, a file or a block, is a clone of the module's statements:
//! those that the engine was given, for a block of the program,
//! and those that the linker parsed, for a module file.
//! Each copy has a source of its own, which records the `@use` that created it.
//! The copy's spans point into that source, whether or not the module's text is registered,
//! so that diagnostics and traces can name the instance a statement belongs to.
//!
//! Any file is a module, and so is each `@module` block in a file.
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
//! The columns that a module declares for an input, with an `@input` or a `@declare`,
//! belong to the module, and are not copied.
//! The named arguments of the module's atoms over the input are placed by them,
//! and the linked program records each input that one of its `@use`s binds
//! ([InputBinding]), whose validation checks that the bound predicate fits the input.
//! Each module that a program uses is also checked on its own,
//! for every value of the declared types of its inputs and parameters
//! (see [module_errors](Engine::module_errors)).
//! A module that passes, bound to predicates that fit its inputs,
//! passes in the linked program too, so the copies of a module report no errors of its own.
//!
//! Copying has two consequences.
//! A module used twice is two independent copies,
//! so `t::reach` and `u::reach` are different predicates over different data.
//! And a name that a module does not offer cannot be referred to,
//! *provided* that no other name resolves to what it was renamed to
//! (see [forbid_owned_name]).
//!
//! Names are resolved *in the module they are written in*:
//! a module's `@base` and `@prefix` declarations apply to the module only,
//! and reach neither the program that uses it nor the blocks inside it.
//! The same holds for its parameters.
//! A block sees nothing of the file or the block around it,
//! and adds nothing to a program until a `@use` names it,
//! so a linked program has no blocks.
//! A `@use` finds its module beside the file that it is written in, also in a block
//! ([find] describes how a `@use` names its module).
//! An `@import` in a module file reads a relative resource beside that file,
//! and one in a block of the program reads it as the program's own imports do.

mod files;
mod find;
mod instances;
mod location;
mod module;
mod names;
mod program;
mod renaming;
mod sources;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_physical::diagnostics::Diagnostic;

pub use self::files::ModuleLookups;
use self::{
    files::identity,
    find::{Context, Definition},
    instances::{InstanceInterface, InstancesByAlias, Unresolved},
    location::Location,
    module::{InstantiatedModule, ModuleFile, block_named, module_at, prefixes_around},
    names::instance_name,
    program::{ProgramBlocks, take_blocks},
    renaming::InstanceRenaming,
};
pub(in crate::engine) use self::{
    files::{ModuleFiles, directory_of, resource_name},
    names::InstanceNames,
    sources::ModuleSources,
};

use crate::{
    analysis::NameScope,
    diagnostics::ModuleError,
    engine::{Engine, reports::Reports, resources::FileAccess, sources::Sources},
    model::{
        ArgumentDeclaration, Directive, Identifier, IdentifierRenaming, IdentifierRole,
        InputDirective, PrefixDirective, Program, SourceId, Span, Statement, UseDirective,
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
    /// Instantiates a program's modules and resolves its module-qualified names,
    /// and removes its `@module` blocks (see the module documentation).
    ///
    /// The module files and the copies of the modules are [sources](Engine::sources) of the
    /// linked program, and the problems and warnings are added to the engine's reports.
    /// The module files are read through `files`, as by every linking of one call of the engine.
    pub(in crate::engine) fn link_program(
        &mut self,
        program: Program,
        files: &mut ModuleFiles,
    ) -> Linked {
        self.link_reaching(program, &mut HashSet::new(), files)
    }

    /// Links a program as [link_program](Self::link_program) does,
    /// and adds to `reached` the paths of the program's blocks that a `@use` copies,
    /// the copies that a problem lies in included.
    pub(in crate::engine) fn link_reaching(
        &mut self,
        program: Program,
        reached: &mut HashSet<Vec<String>>,
        files: &mut ModuleFiles,
    ) -> Linked {
        // The module files must get source ids apart from the program's,
        // whose text need not be registered.
        self.sources.reserve_files(&program);
        let (copied, program) = take_blocks(program);
        let mut taken = Vec::new();
        let blocks = ProgramBlocks::of(&copied, program.incomplete, &mut taken);
        let mut linker = self.linker(blocks, reached, files);
        for problem in taken {
            linker.report(problem);
        }

        linker.link(program, &[])
    }

    /// Links the `@module` block at `path` in a program as a program of its own,
    /// and adds to `reached` the paths of the program's blocks that a `@use` copies,
    /// the copies that a problem lies in included.
    ///
    /// The block's names are resolved in its own scope,
    /// and its `@use`s find their modules from the block outwards, as in a copy of the block.
    /// The blocks of the program whose names are taken are problems of the program's own
    /// linking, and are not reported here.
    pub(in crate::engine) fn link_block(
        &mut self,
        program: &Program,
        path: &[String],
        reached: &mut HashSet<Vec<String>>,
        files: &mut ModuleFiles,
    ) -> Linked {
        self.sources.reserve_files(program);
        let blocks = ProgramBlocks::of(&program.statements, program.incomplete, &mut Vec::new());
        let mut linked = self
            .linker(blocks, reached, files)
            .link(block_program(program, path), path);
        linked.prefixes_around = prefixes_around(&program.statements, path);

        linked
    }

    /// Links a module that a program instantiates as a program of its own,
    /// as [link_block](Self::link_block) does for a block of `program`.
    ///
    /// A module file is linked with its spans in the file's own source, which belongs to no
    /// instance, and its `@use`s find their modules as they do in a copy of the module.
    /// `files` are those of the linking that instantiated the module,
    /// so that the module's statements are those that its copies were made from.
    /// Fails with the problems of a module file that cannot be read or does not parse.
    pub(in crate::engine) fn link_module(
        &mut self,
        program: &Program,
        module: &ModuleDefinition,
        files: &mut ModuleFiles,
    ) -> Result<Linked, Vec<Diagnostic>> {
        let Some(location) = &module.definition.file else {
            let blocks = &module.definition.blocks;
            return Ok(self.link_block(program, blocks, &mut HashSet::new(), files));
        };

        let mut reached = HashSet::new();
        let empty = ProgramBlocks::of(&[], false, &mut Vec::new());
        let mut linker = self.linker(empty, &mut reached, files);
        let tree = location.tree(&module.tree, linker.roots).to_path_buf();
        let file = linker
            .read(location, &tree, &module.written)
            .map_err(|problem| vec![problem])?;
        let parsed = linker.parsed(file).map_err(|problems| problems.0)?;
        let statements = block_program(&parsed.program, &module.definition.blocks);
        let around = prefixes_around(&parsed.program.statements, &module.definition.blocks);
        let blocks = parsed.blocks.clone();
        let context = Context {
            file: Some(location),
            directory: &location.directory(),
            blocks: &blocks,
            path: &module.definition.blocks,
        };
        let mut linked = linker.link_with(statements, &context, Some(&module.tree));
        linked.prefixes_around = around;

        Ok(linked)
    }

    /// Returns a linker of the program whose blocks are given,
    /// which reads the module files through `files`.
    fn linker<'a>(
        &'a mut self,
        program: ProgramBlocks<'a>,
        reached: &'a mut HashSet<Vec<String>>,
        files: &'a mut ModuleFiles,
    ) -> Linker<'a> {
        Linker {
            sources: &mut self.sources,
            reports: &mut self.reports,
            roots: &self.settings.modules.roots,
            texts: self.settings.modules.texts(),
            access: self.settings.access(),
            program,
            files,
            warned: HashSet::new(),
            count: 0,
            type_scopes: HashMap::new(),
            reached,
            finished: Vec::new(),
            modules: Vec::new(),
            bindings: Vec::new(),
            namespaces: Vec::new(),
            offered: HashMap::new(),
        }
    }
}

/// Returns the paths of the `@module` blocks of a program, each before the blocks inside it.
///
/// Of the blocks of one name in the same file or block, the first is the block of that name,
/// and the others have no path.
pub(in crate::engine) fn block_paths(program: &Program) -> Vec<Vec<String>> {
    /// Adds the paths of the blocks among `statements`, which lie inside the block at `path`.
    fn add(statements: &[Statement], path: &mut Vec<String>, paths: &mut Vec<Vec<String>>) {
        let mut names: Vec<&str> = Vec::new();
        for statement in statements {
            if let Statement::Module(block) = statement
                && !names.contains(&block.name.as_str())
            {
                names.push(&block.name);
                path.push(block.name.clone());
                paths.push(path.clone());
                add(&block.statements, path, paths);
                path.pop();
            }
        }
    }

    let mut paths = Vec::new();
    add(&program.statements, &mut Vec::new(), &mut paths);
    paths
}

/// Returns the `@module` block at `path` in a program as a program of its own,
/// or the program itself for an empty path.
///
/// # Panics
///
/// Panics if `path` leads to no block (see [block_named]).
fn block_program(program: &Program, path: &[String]) -> Program {
    let mut statements = &program.statements;
    let mut span = program.span;
    for name in path {
        let block = block_named(statements, name);
        statements = &block.statements;
        span = block.span;
    }

    Program {
        statements: statements.clone(),
        span,
        incomplete: program.incomplete,
    }
}

/// One linking of a program: the sources that module files are registered in,
/// the reports that collect its problems and warnings, and the state that its instantiations
/// share.
struct Linker<'a> {
    /// The engine's sources, in which the module files and their instances are registered.
    sources: &'a mut Sources,
    /// The engine's reports, which collect the problems and the warnings.
    reports: &'a mut Reports,
    /// The module roots by name, with their directories.
    roots: &'a HashMap<String, PathBuf>,
    /// The registered module texts by location, read instead of the files.
    texts: HashMap<Location, Arc<str>>,
    /// How the engine reads files, by which the module files are read.
    access: FileAccess<'a>,
    /// The program being linked, as far as the copies of its blocks need it.
    program: ProgramBlocks<'a>,
    /// The module files that the linkings of this call of the engine read so far.
    files: &'a mut ModuleFiles,
    /// The modules, by [cycle key](Linker::key), whose names offered but never written were
    /// reported.
    warned: HashSet<ModuleKey>,
    /// How many instantiations have been expanded so far.
    count: usize,
    /// The prefix of the type names of each module read so far, in the linked program.
    type_scopes: HashMap<ModuleKey, String>,
    /// The paths of the program's blocks that a `@use` copied so far.
    reached: &'a mut HashSet<Vec<String>>,
    /// The paths of the program's blocks whose copies are complete, in the order of completion.
    finished: Vec<Vec<String>>,
    /// The modules instantiated so far, each once, in the order their copies were completed.
    modules: Vec<ModuleDefinition>,
    /// The inputs that the `@use`s of the program being linked bind.
    bindings: Vec<InputBinding>,
    /// The prefix of the names of each instance made so far.
    namespaces: Vec<String>,
    /// The resolved name of the predicate that each `alias::name` which the program being
    /// linked can write stands for, by that text.
    offered: HashMap<String, String>,
}

/// A module as the chain of instantiations knows it: the canonical path of its file,
/// and the names of the blocks down to the module.
type ModuleKey = (PathBuf, Vec<String>);

/// The problems of a `@use` for which linking makes no copy.
///
/// If the `@use` reads a module file that does not parse, every error of the parse is one
/// of them.
/// There is at least one, except for a `@use` of a `@module` block of an
/// [incomplete](Program::incomplete) program, which has none of its own
/// (see [find](Linker::find)).
struct UseProblems(Vec<Diagnostic>);

impl From<Diagnostic> for UseProblems {
    /// Returns the problems of a `@use` that has one.
    fn from(problem: Diagnostic) -> Self {
        Self(vec![problem])
    }
}

/// A program as linking made it: its statements, the modules it instantiates,
/// and the inputs that its own `@use`s bind.
#[derive(Debug)]
pub(in crate::engine) struct Linked {
    /// The linked program.
    ///
    /// Linking leaves out the copy of a `@use` that does not link,
    /// and each statement that does not resolve.
    /// A predicate that a `@use` that does not link leaves unknown is an input of the linked
    /// program, which may have any facts.
    pub(in crate::engine) program: Program,
    /// The modules that the program instantiates, each once,
    /// a module that another module uses before that one.
    pub(in crate::engine) modules: Vec<ModuleDefinition>,
    /// The inputs that the program's own `@use`s bind, in the order of the `@use`s.
    pub(in crate::engine) bindings: Vec<InputBinding>,
    /// The names of the module instances in the program.
    pub(in crate::engine) instances: InstanceNames,
    /// The `@prefix` directives of the file and the blocks around the program, innermost last,
    /// if it is a `@module` block linked as a program of its own, which reads none of them.
    pub(in crate::engine) prefixes_around: Vec<PrefixDirective>,
}

/// A module that a program instantiates: where it is defined, and the first `@use` of it,
/// from which [link_module](Engine::link_module) links it as a program of its own.
#[derive(Debug, Clone)]
pub(in crate::engine) struct ModuleDefinition {
    /// The key by which the chain of instantiations knows the module.
    key: ModuleKey,
    /// The module's file, or none for a block of the program, and the blocks down to it.
    definition: Definition,
    /// The directory that the module's location is relative to.
    tree: PathBuf,
    /// The first `@use` of the module, as written.
    pub(in crate::engine) written: UseDirective,
}

impl PartialEq for ModuleDefinition {
    /// Returns whether two definitions are of the same module.
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

/// An input of a module that a `@use` binds to a predicate,
/// with what the module declares about the input.
#[derive(Debug, Clone)]
pub(in crate::engine) struct InputBinding {
    /// The predicate that the input is bound to, as the linked program names it.
    pub(in crate::engine) predicate: Identifier,
    /// The input, as the module writes it.
    pub(in crate::engine) input: Identifier,
    /// The alias of the `@use`.
    pub(in crate::engine) alias: String,
    /// The prefix of the module's type names in the linked program.
    pub(in crate::engine) type_scope: String,
    /// The columns that the module declares for the input,
    /// with the module's type names as the linked program names them,
    /// or `None` if the module declares none.
    pub(in crate::engine) columns: Option<Vec<ArgumentDeclaration>>,
    /// The number of the input's arguments, if the module's statements fix it.
    pub(in crate::engine) arity: Option<usize>,
    /// The `@use`.
    pub(in crate::engine) at: Option<Span>,
    /// The module's declaration of the input.
    pub(in crate::engine) declared_at: Option<Span>,
}

impl Linker<'_> {
    /// Returns the directory of the program file with the given source id,
    /// or the working directory for a program without a file.
    fn directory(&self, file: Option<SourceId>) -> PathBuf {
        match file.and_then(|file| self.sources.file_name(file)) {
            Some(name) => directory_of(Path::new(name)),
            None => PathBuf::from("."),
        }
    }

    /// Reports a problem with one `@use`, one statement, or one block of the program being
    /// linked, which the linking goes on without.
    fn report(&mut self, problem: Diagnostic) {
        self.reports.add(problem, self.sources);
    }

    /// Links a program (see [link_program](Engine::link_program)),
    /// whose `@use`s are written in the program's block at `path`.
    ///
    /// The blocks whose copies are complete but not part of the linked program leave `reached`,
    /// since no check of the linked program covers them:
    /// those that a `@use` that does not link copied.
    fn link(self, program: Program, path: &[String]) -> Linked {
        let blocks = self.program.blocks.clone();
        let context = Context {
            file: None,
            directory: &Location::program(),
            blocks: &blocks,
            path,
        };
        self.link_with(program, &context, None)
    }

    /// Links a program whose `@use`s are written in `context`, as [link](Self::link) does.
    ///
    /// `tree` is the directory that the locations of modules are relative to,
    /// or `None` for the directory of the file that contains each `@use`.
    fn link_with(mut self, program: Program, context: &Context<'_>, tree: Option<&Path>) -> Linked {
        let program = self.link_statements(program, context, tree);

        Linked {
            program,
            modules: self.modules,
            bindings: self.bindings,
            instances: InstanceNames::new(self.namespaces, self.offered),
            prefixes_around: Vec::new(),
        }
    }

    /// Links a program, as [link_with](Self::link_with) describes.
    fn link_statements(
        &mut self,
        program: Program,
        context: &Context<'_>,
        tree: Option<&Path>,
    ) -> Program {
        // A program without a `@use` instantiates nothing. A qualified name
        // in it belongs to no instantiation, and translation reports it.
        // In an incomplete program, a `@use` may be a statement that did not parse.
        let incomplete = program.incomplete;
        let is_use =
            |statement: &Statement| matches!(statement, Statement::Directive(Directive::Use(_)));
        if !incomplete && !program.statements.iter().any(is_use) {
            return Program {
                statements: program
                    .statements
                    .into_iter()
                    .filter(|statement| !matches!(statement, Statement::Module(_)))
                    .collect(),
                span: program.span,
                incomplete: program.incomplete,
            };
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
        // statements that reference it are rewritten.
        // A `@use` that does not link makes an empty copy, and its problems are the only ones
        // about it.
        let names = ProgramNames {
            scope: &scope,
            aliases: &aliases,
        };
        let mut instances = InstancesByAlias::default();
        let mut unlinked: HashSet<String> = HashSet::new();
        let mut copies = Vec::with_capacity(aliases.len());
        for statement in &program.statements {
            let Statement::Directive(Directive::Use(directive)) = statement else {
                continue;
            };

            let (finished, bound) = (self.finished.len(), self.bindings.len());
            let named = self.namespaces.len();
            match self.copy_for(directive, &names, context, tree, &mut instances) {
                Ok(copy) => copies.push(copy),
                Err(UseProblems(problems)) => {
                    for problem in problems {
                        self.report(problem);
                    }

                    // No check of the linked program covers the blocks that only this
                    // `@use` copied, its bindings bind nothing, and it makes no instance.
                    let abandoned = self.finished.split_off(finished);
                    self.reached.retain(|block| {
                        !abandoned.contains(block) || self.finished.contains(block)
                    });
                    self.bindings.truncate(bound);
                    self.namespaces.truncate(named);
                    unlinked.insert(directive.alias.clone());
                    copies.push(Vec::new());
                }
            }
        }

        // An alias stands for the `@use` that links with it, whichever other `@use` takes it.
        unlinked.retain(|alias| !instances.by_alias.contains_key(alias));

        // In an incomplete program, an alias that no `@use` has may be that of a `@use` that
        // did not parse, which is a `@use` that does not link.
        let is_unlinked = |alias: &str| {
            unlinked.contains(alias) || (incomplete && !instances.by_alias.contains_key(alias))
        };

        // A `@use` may bind an input to a name that another instance offers,
        // which is known once every instance is.
        // What a `@use` that does not link would offer has no known facts to fit an input.
        // A `@use` whose binding only leads to a name that another `@use` leaves unknown
        // has no problem of its own.
        let mut bindings = Vec::with_capacity(self.bindings.len());
        for mut binding in std::mem::take(&mut self.bindings) {
            if let Identifier::Qualified { module, name } = &binding.predicate {
                if is_unlinked(module) {
                    continue;
                }

                match instances.resolve(module, name, binding.at) {
                    Ok(resolved) => binding.predicate = resolved,
                    Err(unresolved) => {
                        match unresolved {
                            Unresolved::Unknown(problem) => self.report(problem),
                            Unresolved::BoundInCycle(cycle)
                                if cycle.binds(&binding.alias, module, name) =>
                            {
                                self.report(
                                    ModuleError::PassedInCycle {
                                        module: module.clone(),
                                        name: name.clone(),
                                    }
                                    .at(binding.at),
                                );
                            }
                            _ => {}
                        }
                        continue;
                    }
                }
            }

            bindings.push(binding);
        }
        self.bindings = bindings;

        // A name that an instance offers stands for a predicate of the instance,
        // or for the predicate of the program that the `@use` binds to an offered input.
        for (alias, instance) in &instances.by_alias {
            for name in instance.public.keys() {
                if let Ok(reached) = instances.resolve(alias, name, None)
                    && let Some(predicate) = scope.lookup(&reached)
                {
                    self.offered.insert(instance_name(alias, name), predicate);
                }
            }
        }

        // Each copy takes the place of its `@use`, and the blocks are dropped.
        // Each statement notes whether the program wrote it itself.
        let mut copies = copies.into_iter();
        let mut linked: Vec<(Statement, bool)> = Vec::with_capacity(program.statements.len());
        for statement in program.statements {
            match statement {
                Statement::Directive(Directive::Use(_)) => {
                    let copy = copies.next().expect("every `@use` made a copy");
                    linked.extend(copy.into_iter().map(|statement| (statement, false)));
                }
                Statement::Module(_) => {}
                statement => linked.push((statement, true)),
            }
        }

        // Every remaining `alias::name` is resolved here, including one in
        // an instantiation's statements because a `@use` *bound* an input
        // to it, whose meaning nothing before this point could know. Only
        // the names that the program wrote itself are checked against what
        // the instantiations own, since the statements copied from modules
        // consist of exactly the owned names.
        // A predicate that the problem of a `@use` leaves unknown becomes an input of the
        // linked program: one that a `@use` that does not link would offer,
        // and one behind a name that a `@use` binds to an unknown name or in a cycle.
        // A statement that names anything else of a `@use` that does not link is left out.
        let mut unknown_predicates: Vec<Identifier> = Vec::new();
        let mut statements = Vec::with_capacity(linked.len());
        for (mut statement, written_here) in linked {
            let mut names_unlinked = false;
            let mut resolve = |identifier: &Identifier,
                               role: IdentifierRole,
                               span: Option<Span>|
             -> Result<Option<Identifier>, Diagnostic> {
                match identifier {
                    Identifier::Qualified { module, name } => {
                        let of_unlinked = is_unlinked(module);
                        names_unlinked |= of_unlinked;
                        let resolved = match role {
                            IdentifierRole::Predicate if of_unlinked => None,
                            IdentifierRole::TypeName => {
                                Some(instances.resolve_type(module, name, span)?)
                            }
                            _ => match instances.resolve(module, name, span) {
                                Ok(resolved) => Some(resolved),
                                // A statement copied from a module reads an unknown name
                                // only where a `@use` binds an input to it.
                                Err(Unresolved::Unknown(problem))
                                    if written_here || of_unlinked =>
                                {
                                    return Err(problem);
                                }
                                Err(_) => None,
                            },
                        };

                        Ok(Some(resolved.unwrap_or_else(|| {
                            let unknown = Identifier::Iri(instance_name(module, name));
                            if role == IdentifierRole::Predicate
                                && !unknown_predicates.contains(&unknown)
                            {
                                unknown_predicates.push(unknown.clone());
                            }

                            unknown
                        })))
                    }
                    other => {
                        if written_here && role == IdentifierRole::Predicate {
                            forbid_owned_name(other, &scope, &aliases, span)?;
                        }

                        Ok(None)
                    }
                }
            };
            match statement.rename_identifiers(&mut resolve) {
                Ok(()) => statements.push(statement),
                Err(_) if names_unlinked => {}
                Err(problem) => self.report(problem),
            }
        }
        statements.extend(unknown_predicates.into_iter().map(|predicate| {
            Statement::Directive(Directive::Input(InputDirective {
                predicate,
                columns: None,
                span: None,
            }))
        }));

        Program {
            statements,
            span: program.span,
            incomplete: program.incomplete,
        }
    }
}

/// How the program being linked names things: its scope, and the aliases of its `@use`s.
struct ProgramNames<'a> {
    /// The program's own scope.
    scope: &'a NameScope,
    /// The alias of every `@use` of the program.
    aliases: &'a [String],
}

impl Linker<'_> {
    /// Makes the copy of a module for one `@use` of the program being linked,
    /// and adds its instance to `instances`.
    ///
    /// `context` and `tree` are those of [link_with](Self::link_with).
    fn copy_for(
        &mut self,
        directive: &UseDirective,
        names: &ProgramNames<'_>,
        context: &Context<'_>,
        tree: Option<&Path>,
        instances: &mut InstancesByAlias,
    ) -> Result<Vec<Statement>, UseProblems> {
        // A predicate a `@use` binds is a name of the using program,
        // and is checked like any other name it writes.
        for (_, actual) in &directive.bindings {
            if !matches!(actual, Identifier::Qualified { .. }) {
                forbid_owned_name(actual, names.scope, names.aliases, directive.span)?;
            }
        }

        let directory = match tree {
            Some(tree) => tree.to_path_buf(),
            None => self.directory(directive.span.map(|span| span.file)),
        };
        let mut chain = Vec::new();
        let (statements, instance) =
            self.instantiate(directive, directive, context, &directory, "", &mut chain)?;
        instances.add(directive, instance)?;

        Ok(statements)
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
    /// Returns the key by which the chain of instantiations knows a module:
    /// the path by which its file is [known](Self::file_key), and the names of its blocks.
    fn key(&self, definition: &Definition, program: &Path) -> ModuleKey {
        let path = match &definition.file {
            Some(location) => self.file_key(&location.file(location.tree(program, self.roots))),
            None => self.program_block_file(&definition.blocks),
        };

        (path, definition.blocks.clone())
    }

    /// Returns the prefix of the type names of the module `key` in the linked program.
    ///
    /// It is the module's name as the first `@use` that reaches the module writes it,
    /// with a number after it if another module has that prefix.
    /// The type names of a module are the same in all of its instances,
    /// so the prefix names the module and no instance.
    fn type_scope(&mut self, key: &ModuleKey, directive: &UseDirective) -> String {
        if let Some(scope) = self.type_scopes.get(key) {
            return scope.clone();
        }

        let name = directive.module.to_string();
        let mut scope = format!("{name}{INSTANCE_SEPARATOR}");
        let mut number = 1;
        while self.type_scopes.values().any(|taken| *taken == scope) {
            number += 1;
            scope = format!("{name}'{number}{INSTANCE_SEPARATOR}");
        }

        self.type_scopes.insert(key.clone(), scope.clone());
        scope
    }

    /// Counts one more instantiation, of the module `key` by the given `@use`.
    ///
    /// `chain` lists the modules being instantiated.
    /// Returns an error for a module already being instantiated (a cycle),
    /// a chain deeper than [MAX_DEPTH], and more instantiations than [MAX_INSTANTIATIONS].
    fn enter(
        &mut self,
        directive: &UseDirective,
        key: &ModuleKey,
        chain: &[ModuleKey],
    ) -> Result<(), Diagnostic> {
        if chain.contains(key) {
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

    /// Reads the module file at a location, or the block at `path` in it,
    /// for the copy that the `@use` `written` makes.
    ///
    /// Returns the file, and the module's statements and scope.
    /// The statements are cloned from the parsed file,
    /// and those of their spans that lie in the file are moved to a new instance of it.
    fn read_module(
        &mut self,
        location: &Location,
        path: &[String],
        program: &Path,
        directive: &UseDirective,
        written: &UseDirective,
    ) -> Result<(ModuleFile, (Vec<Statement>, NameScope)), UseProblems> {
        let tree = location.tree(program, self.roots).to_path_buf();
        let file_path = location.file(&tree);
        let file = self.read(location, &tree, directive)?;
        let parsed = self.parsed(file)?;
        let blocks = parsed.blocks.clone();
        let (mut statements, scope) = module_at(&parsed.program.statements, path)?;

        let instance = self.sources.add_instance(file, written.clone());
        for statement in &mut statements {
            statement.move_spans(file, instance);
        }

        let file = ModuleFile {
            location: Some(location.clone()),
            directory: location.directory(),
            tree: program.to_path_buf(),
            blocks,
            name: Some(identity(&file_path)),
        };

        Ok((file, (statements, scope)))
    }

    /// Instantiates one `@use`, and returns the statements it contributes
    /// and the instance that a reference is resolved against.
    ///
    /// `directive` is the `@use` with its bindings renamed for the using
    /// program or module, and `written` the same `@use` as written, which
    /// the instance's source records.
    /// `context` says where the `@use` is written,
    /// and `program` is its program directory (see [location]).
    /// `namespace` is the prefix of the using program's or module's own names,
    /// so that the names of a module used inside a module carry the whole path of aliases.
    /// `chain` lists the modules being instantiated, so that a cycle is an error rather than
    /// a hang.
    fn instantiate(
        &mut self,
        directive: &UseDirective,
        written: &UseDirective,
        context: &Context<'_>,
        program: &Path,
        namespace: &str,
        chain: &mut Vec<ModuleKey>,
    ) -> Result<(Vec<Statement>, InstanceInterface), UseProblems> {
        let definition = self.find(directive, context, program)?;
        let found = definition.clone();
        let block = definition.file.is_none().then(|| definition.blocks.clone());
        if let Some(block) = &block {
            self.reached.insert(block.clone());
        }
        let key = self.key(&definition, program);
        self.enter(directive, &key, chain)?;
        let (file, module) = match &definition.file {
            Some(location) => {
                self.read_module(location, &definition.blocks, program, directive, written)?
            }
            None => self.read_program_block(&definition.blocks, written)?,
        };

        let types = self.type_scope(&key, directive);
        let module = InstantiatedModule::new(
            file,
            definition.blocks,
            module,
            directive,
            namespace,
            &types,
        )?;
        let public = module.public()?;

        // A module's own `@use`s are resolved where it is defined, and
        // their instances nest inside this one.
        chain.push(key.clone());
        let nested = self.expand_nested(&module, chain);
        chain.pop();
        let (nested, mut expanded) = nested?;

        let mut renaming = InstanceRenaming::new(&module, &nested);
        expanded.extend(module.own_statements(&mut renaming)?);
        module.parameters(&mut expanded, directive)?;

        // The bindings of a `@use` inside a module are checked by the check of that module.
        if namespace.is_empty() {
            let bindings = module.input_bindings(directive, &types, &mut renaming)?;
            self.bindings.extend(bindings);
        }

        // A module used twice reports only once the names it offers but never writes.
        if self.warned.insert(key.clone())
            && let Some(warning) = module.unwritten_names(directive, &public)
        {
            self.reports.add(warning, self.sources);
        }
        if let Some(block) = block {
            self.finished.push(block);
        }
        if !self.modules.iter().any(|module| module.key == key) {
            self.modules.push(ModuleDefinition {
                key,
                definition: found,
                tree: program.to_path_buf(),
                written: written.clone(),
            });
        }
        self.namespaces.push(module.namespace.clone());

        Ok((
            expanded,
            InstanceInterface {
                public,
                types: module.types.linked.clone(),
                blocks: module.inner_blocks(),
                module: directive.module.to_string(),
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
        chain: &mut Vec<ModuleKey>,
    ) -> Result<(InstancesByAlias, Vec<Statement>), UseProblems> {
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

        let context = module.context();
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
                        let problem = later_alias(problem, actual, &declared, &nested, inner.span);
                        return Err(problem.into());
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
                &context,
                &module.file.tree,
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
