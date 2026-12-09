//! Linking: instantiating the modules that a program uses, into the program the engine holds.
//!
//! A *linked* program has no `@use` directive and no module-qualified name.
//! The program methods and the check link their programs before anything else.
//! Linking is not a rewrite that tracing reverses:
//! diagnostics and traces show the linked program, instance names included.
//! Each instance of a module file is registered as a source of its own,
//! which records the `@use` that created it,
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
//! Names are resolved *in the file they are written in*:
//! a module's `@base` and `@prefix` declarations apply to the module only,
//! and to the blocks inside it, and never reach the program that uses it.
//! The same holds for its parameters and for the files it reads:
//! a `@use` and an `@import` in a module file are resolved against the module's directory
//! ([find] describes how a `@use` names its module).
//! A block sees nothing of the module around it but these declarations,
//! and adds nothing to a program until a `@use` names it,
//! so a linked program has no blocks.

mod files;
mod find;
mod instances;
mod location;
mod module;
mod program;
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

use nemo_physical::diagnostics::{Diagnostic, Severity};

pub(in crate::engine) use self::{files::directory_of, sources::ModuleSources};
use self::{
    files::{anchor_import_resources, identity},
    find::{Blocks, Context, Definition},
    instances::{InstanceInterface, InstancesByAlias},
    location::Location,
    module::{InstantiatedModule, ModuleFile, take_block},
    program::ProgramBlocks,
    renaming::InstanceRenaming,
};

use crate::{
    analysis::NameScope,
    diagnostics::ModuleError,
    engine::{Engine, reports::Reports, sources::Sources},
    model::{
        ColumnDeclaration, Directive, Identifier, IdentifierRenaming, IdentifierRole, Program,
        SourceId, Span, Statement, UseDirective,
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
    /// linked program, and warnings are added to the engine's reports.
    pub(in crate::engine) fn link_program(
        &mut self,
        program: Program,
    ) -> Result<Linked, Diagnostic> {
        self.link_reaching(program, &mut HashSet::new())
    }

    /// Links a program as [link_program](Self::link_program) does,
    /// and adds to `reached` the paths of the program's blocks that a `@use` copies.
    /// If linking fails, it adds those of the copies that the failure lies in.
    pub(in crate::engine) fn link_reaching(
        &mut self,
        program: Program,
        reached: &mut HashSet<Vec<String>>,
    ) -> Result<Linked, Diagnostic> {
        // The module files must get source ids apart from the program's,
        // whose text need not be registered.
        self.sources.reserve_files(&program);
        let blocks = ProgramBlocks::of(&program, &self.sources)?;
        self.linker(blocks, reached).link(program, &[])
    }

    /// Links the `@module` block at `path` in a program as a program of its own,
    /// and adds to `reached` the paths of the program's blocks that a `@use` copies.
    /// If linking fails, it adds those of the copies that the failure lies in.
    ///
    /// The block's names are resolved in its scope, with the declarations around it,
    /// and its `@use`s find their modules from the block outwards, as in a copy of the block.
    pub(in crate::engine) fn link_block(
        &mut self,
        program: &Program,
        path: &[String],
        reached: &mut HashSet<Vec<String>>,
    ) -> Result<Linked, Diagnostic> {
        self.sources.reserve_files(program);
        let blocks = ProgramBlocks::of(program, &self.sources)?;
        self.linker(blocks, reached)
            .link(block_program(program, path), path)
    }

    /// Links a module that a program instantiates as a program of its own,
    /// as [link_block](Self::link_block) does for a block of `program`.
    ///
    /// A module file is parsed under a source of its own, which belongs to no instance,
    /// and its `@use`s find their modules as they do in a copy of the module.
    pub(in crate::engine) fn link_module(
        &mut self,
        program: &Program,
        module: &ModuleDefinition,
    ) -> Result<Linked, Diagnostic> {
        let Some(location) = &module.definition.file else {
            return self.link_block(program, &module.definition.blocks, &mut HashSet::new());
        };

        let mut reached = HashSet::new();
        let empty = ProgramBlocks::of(&Program::default(), &self.sources)?;
        let mut linker = self.linker(empty, &mut reached);
        let tree = location.tree(&module.tree, linker.roots).to_path_buf();
        let file = linker.read(location, &tree, &module.written)?;
        let text = linker.sources.text(file).unwrap_or_default().to_owned();
        let (parsed, diagnostics) = Program::parse_with_file(&text, file);
        if let Some(problem) = diagnostics
            .into_iter()
            .find(|diagnostic| diagnostic.severity() == Severity::Error)
        {
            return Err(problem);
        }

        let blocks = Blocks::of(&parsed.statements)?;
        let context = Context {
            file: Some(location),
            directory: &location.directory(),
            blocks: &blocks,
            path: &module.definition.blocks,
        };
        let statements = block_program(&parsed, &module.definition.blocks);
        linker.link_with(statements, &context, Some(&module.tree))
    }

    /// Returns a linker of the program whose blocks are given.
    fn linker<'a>(
        &'a mut self,
        program: ProgramBlocks,
        reached: &'a mut HashSet<Vec<String>>,
    ) -> Linker<'a> {
        Linker {
            sources: &mut self.sources,
            reports: &mut self.reports,
            roots: &self.settings.modules.roots,
            texts: self.settings.modules.texts(),
            program,
            files: HashMap::new(),
            blocks: HashMap::new(),
            reported: HashSet::new(),
            warned: HashSet::new(),
            count: 0,
            type_scopes: HashMap::new(),
            reached,
            finished: HashSet::new(),
            modules: Vec::new(),
            bindings: Vec::new(),
        }
    }
}

/// Returns the paths of the `@module` blocks of a program, each before the blocks inside it,
/// or none if two blocks in one file or block have the same name.
pub(in crate::engine) fn block_paths(program: &Program) -> Vec<Vec<String>> {
    /// Adds the paths of the blocks among `statements`, which lie inside the block at `path`.
    fn add(statements: &[Statement], path: &mut Vec<String>, paths: &mut Vec<Vec<String>>) {
        for statement in statements {
            if let Statement::Module(block) = statement {
                path.push(block.name.clone());
                paths.push(path.clone());
                add(&block.statements, path, paths);
                path.pop();
            }
        }
    }

    if Blocks::of(&program.statements).is_err() {
        return Vec::new();
    }

    let mut paths = Vec::new();
    add(&program.statements, &mut Vec::new(), &mut paths);
    paths
}

/// Returns the `@module` block at `path` in a program as a program of its own:
/// the `@prefix` declarations around the block and the `@base` that holds there,
/// then the block's statements, whose declarations replace them.
fn block_program(program: &Program, path: &[String]) -> Program {
    let is_base =
        |statement: &&Statement| matches!(statement, Statement::Directive(Directive::Base(_)));
    let is_prefix =
        |statement: &&Statement| matches!(statement, Statement::Directive(Directive::Prefix(_)));

    let mut base = None;
    let mut prefixes = Vec::new();
    let mut statements = &program.statements;
    let mut span = program.span;
    for name in path {
        // The first `@base` of a file or block counts, and replaces the one around it.
        if let Some(own) = statements.iter().find(is_base) {
            base = Some(own);
        }
        prefixes.extend(statements.iter().filter(is_prefix));
        let block = statements
            .iter()
            .find_map(|statement| match statement {
                Statement::Module(block) if block.name == *name => Some(block),
                _ => None,
            })
            .expect("the path leads to a block");
        statements = &block.statements;
        span = block.span;
    }
    if statements.iter().any(|statement| is_base(&statement)) {
        base = None;
    }

    Program {
        statements: base
            .into_iter()
            .chain(prefixes)
            .chain(statements)
            .cloned()
            .collect(),
        span,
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
    /// The program being linked, as far as the copies of its blocks need it.
    program: ProgramBlocks,
    /// The module files read so far, by the name they are registered under.
    files: HashMap<String, SourceId>,
    /// The blocks of the module files read so far.
    blocks: HashMap<SourceId, Blocks>,
    /// The module files whose parser warnings were reported.
    ///
    /// A module used twice is parsed and instantiated once per instance,
    /// but its warnings are reported once.
    reported: HashSet<SourceId>,
    /// The modules, by [cycle key](Linker::key), whose names offered but never written were
    /// reported.
    warned: HashSet<ModuleKey>,
    /// How many instantiations have been expanded so far.
    count: usize,
    /// The prefix of the type names of each module read so far, in the linked program.
    type_scopes: HashMap<ModuleKey, String>,
    /// The paths of the program's blocks that a `@use` copied so far.
    reached: &'a mut HashSet<Vec<String>>,
    /// The paths of the program's blocks whose copies are complete.
    finished: HashSet<Vec<String>>,
    /// The modules instantiated so far, each once, in the order their copies were completed.
    modules: Vec<ModuleDefinition>,
    /// The inputs that the `@use`s of the program being linked bind.
    bindings: Vec<InputBinding>,
}

/// A module as the chain of instantiations knows it: the canonical path of its file,
/// and the names of the blocks down to the module.
type ModuleKey = (PathBuf, Vec<String>);

/// A program as linking made it: its statements, the modules it instantiates,
/// and the inputs that its own `@use`s bind.
#[derive(Debug)]
pub(in crate::engine) struct Linked {
    /// The linked program.
    pub(in crate::engine) program: Program,
    /// The modules that the program instantiates, each once,
    /// a module that another module uses before that one.
    pub(in crate::engine) modules: Vec<ModuleDefinition>,
    /// The inputs that the program's own `@use`s bind, in the order of the `@use`s.
    pub(in crate::engine) bindings: Vec<InputBinding>,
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
    pub(in crate::engine) columns: Option<Vec<ColumnDeclaration>>,
    /// The number of the input's arguments, if the module's statements fix it.
    pub(in crate::engine) arity: Option<usize>,
    /// The `@use`.
    pub(in crate::engine) at: Option<Span>,
    /// The module's declaration of the input.
    pub(in crate::engine) declared_at: Option<Span>,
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

    /// Links a program (see [link_program](Engine::link_program)),
    /// whose `@use`s are written in the program's block at `path`.
    ///
    /// If linking fails, the blocks whose copies are complete leave `reached`,
    /// since no check of the linked program covers them.
    fn link(self, program: Program, path: &[String]) -> Result<Linked, Diagnostic> {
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
    fn link_with(
        mut self,
        program: Program,
        context: &Context<'_>,
        tree: Option<&Path>,
    ) -> Result<Linked, Diagnostic> {
        let linked = self.link_statements(program, context, tree);
        if linked.is_err() {
            let finished = std::mem::take(&mut self.finished);
            self.reached.retain(|block| !finished.contains(block));
        }

        Ok(Linked {
            program: linked?,
            modules: self.modules,
            bindings: self.bindings,
        })
    }

    /// Links a program, as [link_with](Self::link_with) describes.
    fn link_statements(
        &mut self,
        program: Program,
        context: &Context<'_>,
        tree: Option<&Path>,
    ) -> Result<Program, Diagnostic> {
        // A program without a `@use` instantiates nothing. A qualified name
        // in it belongs to no instantiation, and translation reports it.
        let is_use =
            |statement: &Statement| matches!(statement, Statement::Directive(Directive::Use(_)));
        if !program.statements.iter().any(is_use) {
            return Ok(Program {
                statements: program
                    .statements
                    .into_iter()
                    .filter(|statement| !matches!(statement, Statement::Module(_)))
                    .collect(),
                span: program.span,
            });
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
        let mut instances = InstancesByAlias::default();
        let mut copies = Vec::with_capacity(aliases.len());
        for statement in &program.statements {
            let Statement::Directive(Directive::Use(directive)) = statement else {
                continue;
            };

            // A predicate a `@use` binds is a name of the using program,
            // and is checked like any other name it writes.
            for (_, actual) in &directive.bindings {
                if !matches!(actual, Identifier::Qualified { .. }) {
                    forbid_owned_name(actual, &scope, &aliases, directive.span)?;
                }
            }

            let directory = match tree {
                Some(tree) => tree.to_path_buf(),
                None => self.directory(directive.span),
            };
            let mut chain = Vec::new();
            let (statements, instance) =
                self.instantiate(directive, directive, context, &directory, "", &mut chain)?;
            instances.add(directive, instance)?;
            copies.push(statements);
        }

        // A `@use` may bind an input to a name that another instance offers,
        // which is known once every instance is.
        for binding in &mut self.bindings {
            if let Identifier::Qualified { module, name } = &binding.predicate {
                binding.predicate = instances.resolve(module, name, binding.at)?;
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
        let mut statements = Vec::with_capacity(linked.len());
        for (mut statement, written_here) in linked {
            let mut resolve = |identifier: &Identifier,
                               role: IdentifierRole,
                               span: Option<Span>|
             -> Result<Option<Identifier>, Diagnostic> {
                match identifier {
                    Identifier::Qualified { module, name } => match role {
                        IdentifierRole::TypeName => instances.resolve_type(module, name, span),
                        _ => instances.resolve(module, name, span),
                    }
                    .map(Some),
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
    /// Returns the key by which the chain of instantiations knows a module:
    /// the canonical path of its file, and the names of its blocks.
    fn key(&self, definition: &Definition, program: &Path) -> ModuleKey {
        let path = match &definition.file {
            Some(location) => {
                let path = location.file(location.tree(program, self.roots));
                fs::canonicalize(&path).unwrap_or(path)
            }
            None => self.program.canonical(),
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
    fn read_module(
        &mut self,
        location: &Location,
        path: &[String],
        program: &Path,
        directive: &UseDirective,
        written: &UseDirective,
    ) -> Result<(ModuleFile, (Vec<Statement>, NameScope)), Diagnostic> {
        let tree = location.tree(program, self.roots).to_path_buf();
        let file_path = location.file(&tree);
        let file = self.read(location, &tree, directive)?;
        let instance = self.sources.add_instance(file, written.clone());
        let statements = self.parse(file, instance)?;
        let blocks = match self.blocks.get(&file) {
            Some(blocks) => blocks.clone(),
            None => {
                let blocks = Blocks::of(&statements)?;
                self.blocks.insert(file, blocks.clone());
                blocks
            }
        };

        let scope = NameScope::of(&statements);
        let module = take_block(statements, scope, path)?;
        let file = ModuleFile {
            location: Some(location.clone()),
            directory: location.directory(),
            blocks,
            imports: Some(directory_of(&file_path)),
            name: Some(identity(&file_path)),
        };

        Ok((file, module))
    }

    /// Instantiates one `@use`, and returns the statements it contributes
    /// and the instance that a reference is resolved against.
    ///
    /// `directive` is the `@use` with its bindings renamed for the using
    /// program or module, and `written` the same `@use` as written, which
    /// the instance's source records.
    /// `context` says where the `@use` is written,
    /// and `program` is the directory of the program that contains the outermost `@use`.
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
    ) -> Result<(Vec<Statement>, InstanceInterface), Diagnostic> {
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
        let nested = self.expand_nested(&module, program, chain);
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
            self.finished.insert(block);
        }
        if !self.modules.iter().any(|module| module.key == key) {
            self.modules.push(ModuleDefinition {
                key,
                definition: found,
                tree: program.to_path_buf(),
                written: written.clone(),
            });
        }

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
        program: &Path,
        chain: &mut Vec<ModuleKey>,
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

            let (inner_statements, inner_instance) =
                self.instantiate(&inner, written, &context, program, &module.namespace, chain)?;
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
