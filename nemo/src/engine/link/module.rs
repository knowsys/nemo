//! A module as one instantiation reads it: its statements, scope, inputs and bindings.

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
};

use nemo_io::{file_format::FileFormat, sparql::SparqlQuery};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::{NameScope, PredicateArguments, arguments::placed_arguments},
    diagnostics::{AboutResource, ModuleError, TranslationError},
    engine::link::{
        INSTANCE_SEPARATOR, InputBinding, InstanceRenaming, RegisteredResources,
        anchor_import_resources,
        find::{Blocks, Context},
        location::Location,
    },
    model::{
        Atom, ColumnDeclaration, DeclareDirective, Directive, Identifier, Literal, ModuleBlock,
        OptionValue, PrefixDirective, Span, Statement, Term, TermKind, UseDirective,
    },
};

/// The file that a module is defined in, as one instantiation reads it.
pub(super) struct ModuleFile {
    /// The module file, or `None` for the program being linked.
    pub(super) location: Option<Location>,
    /// The location of the file's directory, which the module's own `@use`s are resolved
    /// against.
    pub(super) directory: Location,
    /// The program directory of the module's own `@use`s (see [Location::tree]).
    pub(super) tree: PathBuf,
    /// The `@module` blocks that the module's own `@use`s find by name:
    /// those of the module file, or those of the program being linked.
    pub(super) blocks: Blocks,
    /// The directory that the module's own `@import`s are resolved against,
    /// or `None` for a block of the program being linked,
    /// whose imports are resolved as the program's own are.
    pub(super) imports: Option<PathBuf>,
    /// The file's name in diagnostics,
    /// or `None` for a file of the program whose text is not registered.
    pub(super) name: Option<String>,
}

/// A module file or a `@module` block, as one instantiation reads it.
pub(super) struct InstantiatedModule {
    /// The file that the module is defined in.
    pub(super) file: ModuleFile,
    /// The names of the blocks from the file's top level down to the module,
    /// which are none for the file itself.
    pub(super) path: Vec<String>,
    /// Its statements, with their spans in the source of this instantiation.
    pub(super) statements: Vec<Statement>,
    /// Its name scope, which its own `@base` and `@prefix` directives declare.
    pub(super) scope: NameScope,
    /// The input predicates it declares: each resolved in its scope, and as written.
    inputs: Vec<(String, Identifier)>,
    /// The arguments of its predicates as its own statements fix them,
    /// with the columns that it declares for its inputs.
    pub(super) arguments: PredicateArguments,
    /// Its inputs' bindings: each resolved input, and the predicate the
    /// `@use` binds it to.
    pub(super) bindings: HashMap<String, Identifier>,
    /// The prefix of every name of the instantiation:
    /// the namespace of the using program or module, then the alias of the `@use`.
    pub(super) namespace: String,
    /// The type names that the module defines.
    pub(super) types: ModuleTypes,
}

/// The type names that a module defines with `@type name = …`.
///
/// A type name belongs to its module and depends on no input or parameter,
/// so all instances of the module have the same type names.
#[derive(Debug, Default)]
pub(super) struct ModuleTypes {
    /// The type names as the module writes them,
    /// each mapped to the type name in the linked program.
    pub(super) linked: HashMap<String, Identifier>,
}

impl ModuleTypes {
    /// Collects the type names that the statements of a module define.
    ///
    /// `scope` is the prefix of the module's type names in the linked program.
    fn of(statements: &[Statement], scope: &str) -> Self {
        let linked = statements
            .iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Type(directive)) => match &directive.name {
                    Identifier::Bare(name) => Some(name),
                    _ => None,
                },
                _ => None,
            })
            .map(|name| (name.clone(), Identifier::Iri(format!("{scope}{name}"))))
            .collect();

        Self { linked }
    }

    /// Returns the type name in the linked program that a name of the module stands for,
    /// or `None` if the module defines no such type name.
    pub(super) fn get(&self, written: &Identifier) -> Option<&Identifier> {
        match written {
            Identifier::Bare(name) => self.linked.get(name),
            _ => None,
        }
    }
}

impl InstantiatedModule {
    /// Creates a module as the given `@use` instantiates it,
    /// inside the `namespace` of the using program or module.
    ///
    /// `path` leads from the file's top level to the module's block,
    /// and `statements` and `scope` are the module's own.
    /// `types` is the prefix of the module's type names in the linked program.
    /// Fails for a problem with the module's `@input` directives,
    /// or with the bindings of the `@use`.
    pub(super) fn new(
        file: ModuleFile,
        path: Vec<String>,
        (statements, scope): (Vec<Statement>, NameScope),
        directive: &UseDirective,
        namespace: &str,
        types: &str,
    ) -> Result<Self, Diagnostic> {
        let inputs = inputs(&statements, &scope)?;
        let blocks = file.blocks.at(&path).map(Blocks::names);
        let bindings = bindings(directive, &inputs, &scope, blocks.into_iter().flatten())?;
        let types = ModuleTypes::of(&statements, types);
        let arguments = PredicateArguments::of(&statements, |name| scope.lookup(name));

        Ok(Self {
            file,
            path,
            statements,
            scope,
            inputs,
            arguments,
            bindings,
            namespace: format!("{namespace}{}{INSTANCE_SEPARATOR}", directive.alias),
            types,
        })
    }

    /// Returns where the module's own `@use`s are written.
    pub(super) fn context(&self) -> Context<'_> {
        Context {
            file: self.file.location.as_ref(),
            directory: &self.file.directory,
            blocks: &self.file.blocks,
            path: &self.path,
        }
    }

    /// Returns the names of the `@module` blocks directly inside the module.
    pub(super) fn inner_blocks(&self) -> Vec<String> {
        self.file
            .blocks
            .at(&self.path)
            .map(|blocks| blocks.names().map(str::to_owned).collect())
            .unwrap_or_default()
    }

    /// Returns the names the module offers with `@output`, by the unqualified name a
    /// reference uses, mapped to what each stands for in the linked program.
    pub(super) fn public(&self) -> Result<HashMap<String, Identifier>, Diagnostic> {
        let mut public = HashMap::new();
        for statement in &self.statements {
            let Statement::Directive(Directive::Output(directive)) = statement else {
                continue;
            };

            for name in &directive.predicates {
                // A reference is written `alias::name`, so an offered name
                // must be a bare name.
                let Identifier::Bare(plain) = name else {
                    return Err(ModuleError::InterfaceNameNotPlain {
                        name: name.to_string(),
                    }
                    .at(directive.span));
                };

                let resolved = self.scope.resolve(name, directive.span)?;

                // An offered input *is* what it was bound to: the interface
                // passes the predicate through rather than naming an empty
                // one of its own.
                let stands_for = match (self.is_input(&resolved), self.bindings.get(&resolved)) {
                    (true, Some(actual)) => actual.clone(),
                    _ => Identifier::Iri(format!("{}{resolved}", self.namespace)),
                };
                public.insert(plain.clone(), stands_for);
            }
        }

        Ok(public)
    }

    /// Returns the module's own statements renamed for the instantiation.
    ///
    /// Its `@input`, `@output`, `@use`, `@base`, and `@prefix` directives
    /// are consumed by the instantiation and not copied into the using program,
    /// and its `@module` blocks are modules of their own.
    /// A `@declare` of an input belongs to the module's interface, and is not copied either:
    /// the named arguments of the module's atoms over an input are placed by it
    /// (see [place_input_arguments](Self::place_input_arguments)),
    /// and the `@use` checks the bound predicate against the input's types.
    /// The relative resources of the imports of a module file are resolved next to the file
    /// (see [anchor_import_resources]),
    /// and the queries of SPARQL imports are resolved in the module's scope
    /// (see [resolve_sparql_query]).
    pub(super) fn own_statements(
        &self,
        renaming: &mut InstanceRenaming<'_>,
        resources: RegisteredResources<'_>,
    ) -> Result<Vec<Statement>, Diagnostic> {
        let mut renamed = Vec::new();
        for statement in &self.statements {
            if matches!(
                statement,
                Statement::Directive(
                    Directive::Input(_)
                        | Directive::Output(_)
                        | Directive::Use(_)
                        | Directive::Base(_)
                        | Directive::Prefix(_)
                ) | Statement::Module(_)
            ) {
                continue;
            }
            if let Statement::Directive(Directive::Declare(declare)) = statement
                && self.input_of(&declare.predicate).is_some()
            {
                continue;
            }

            let mut statement = statement.clone();
            self.place_input_arguments(&mut statement);
            statement.rename_identifiers(renaming)?;
            if let Some(directory) = &self.file.imports {
                anchor_import_resources(&mut statement, directory, resources);
            }
            resolve_sparql_query(&mut statement, &self.scope)?;
            renamed.push(statement);
        }

        Ok(renamed)
    }

    /// Sets the module's parameters to the values the `@use` supplies.
    ///
    /// The parameters in `expanded` are already renamed for this instantiation,
    /// and the values are already resolved in the scope of the using program.
    /// Returns an error for a value naming no parameter of the module,
    /// and for a parameter left without a value.
    pub(super) fn parameters(
        &self,
        expanded: &mut [Statement],
        directive: &UseDirective,
    ) -> Result<(), Diagnostic> {
        for (name, value) in &directive.values {
            let owned = format!("{}{name}", self.namespace);
            let mut found = false;
            for statement in expanded.iter_mut() {
                if let Statement::Directive(Directive::Parameter(parameter)) = statement
                    && parameter.variable.name == owned
                {
                    parameter.value = Some(value.clone());
                    found = true;
                }
            }

            if !found {
                let module = directive.module.to_string();
                let mut problem = ModuleError::NoSuchParameter {
                    module: module.clone(),
                    name: name.to_owned(),
                }
                .at(directive.span);
                let declares = self.statements.iter().any(|statement| {
                    matches!(statement, Statement::Directive(Directive::Parameter(_)))
                });
                if !declares && let Some(block) = self.inner_blocks().first() {
                    problem = problem.with_note(holds_blocks(&module, block));
                }

                return Err(problem);
            }
        }

        for statement in expanded.iter() {
            if let Statement::Directive(Directive::Parameter(parameter)) = statement
                && parameter.value.is_none()
                && let Some(name) = parameter.variable.name.strip_prefix(&self.namespace)
            {
                return Err(ModuleError::ParameterWithoutValue {
                    module: directive.module.to_string(),
                    name: name.to_owned(),
                }
                .at(parameter.span.or(directive.span))
                .with_hint(format!(
                    "give it a default value, or set it in the `@use`, as `{{ ${name}: value }}`"
                )));
            }
        }

        Ok(())
    }

    /// Returns a warning about the names that the module offers but never writes,
    /// or `None` if it writes every name that it offers.
    ///
    /// Without the warning, the using program would get an always empty predicate without
    /// explanation.
    pub(super) fn unwritten_names(
        &self,
        directive: &UseDirective,
        public: &HashMap<String, Identifier>,
    ) -> Option<Diagnostic> {
        let written = self.written();
        let mut missing: Vec<&str> = public
            .keys()
            .map(String::as_str)
            .filter(|name| {
                let resolved = self
                    .scope
                    .resolve(&Identifier::bare(*name), None)
                    .unwrap_or_default();
                !written.contains(&resolved) && !self.is_input(&resolved)
            })
            .collect();
        if missing.is_empty() {
            return None;
        }

        missing.sort_unstable();
        let names: Vec<String> = missing.iter().map(|name| format!("`{name}`")).collect();
        let mut problem = ModuleError::OffersUnwritten {
            module: directive.module.to_string(),
            count: missing.len().into(),
            names: names.join(", "),
        }
        .diagnostic();

        // Label the `@output` directives that offer a name that is never written.
        let mut offered = false;
        for statement in &self.statements {
            let Statement::Directive(Directive::Output(output)) = statement else {
                continue;
            };

            let offers_missing = output.predicates.iter().any(
                |name| matches!(name, Identifier::Bare(plain) if missing.contains(&plain.as_str())),
            );
            if let (true, Some(span)) = (offers_missing, output.span) {
                problem = problem.with_label(span, "offered here");
                offered = true;
            }
        }

        if !offered && let Some(name) = &self.file.name {
            problem = problem.with_resource(name.clone());
        }

        Some(problem)
    }

    /// Returns whether a resolved name is one of the module's inputs.
    fn is_input(&self, resolved: &str) -> bool {
        self.inputs.iter().any(|(input, _)| input == resolved)
    }

    /// Returns the inputs that a `@use` binds, each with what the module declares about it.
    ///
    /// `type_scope` is the prefix of the module's type names in the linked program,
    /// and `renaming` the instantiation's renaming,
    /// which names the declared types as the linked program does.
    pub(super) fn input_bindings(
        &self,
        directive: &UseDirective,
        type_scope: &str,
        renaming: &mut InstanceRenaming<'_>,
    ) -> Result<Vec<InputBinding>, Diagnostic> {
        let mut bindings = Vec::with_capacity(self.inputs.len());
        for (resolved, written) in &self.inputs {
            let (columns, declared_at) = match self.input_declaration(resolved) {
                Some((columns, span)) => {
                    let mut declaration =
                        Statement::Directive(Directive::Declare(DeclareDirective {
                            predicate: written.clone(),
                            columns: columns.to_vec(),
                            span,
                        }));
                    declaration.rename_identifiers(renaming)?;
                    let Statement::Directive(Directive::Declare(declaration)) = declaration else {
                        unreachable!("renaming keeps the kind of a statement")
                    };
                    (Some(declaration.columns), span)
                }
                None => (None, None),
            };

            bindings.push(InputBinding {
                predicate: self.bindings[resolved].clone(),
                input: written.clone(),
                alias: directive.alias.clone(),
                type_scope: type_scope.to_owned(),
                columns,
                arity: self.arguments.arity(resolved),
                at: directive.span,
                declared_at,
            });
        }

        Ok(bindings)
    }

    /// Returns the columns that the module declares for an input, given by its resolved name,
    /// with the span of the declaration: an `@input` with columns, or a `@declare`.
    fn input_declaration(&self, input: &str) -> Option<(&[ColumnDeclaration], Option<Span>)> {
        self.statements
            .iter()
            .find_map(|statement| match statement {
                Statement::Directive(Directive::Input(directive))
                    if self.scope.lookup(&directive.predicate).as_deref() == Some(input) =>
                {
                    let columns = directive.columns.as_deref()?;
                    Some((columns, directive.span))
                }
                Statement::Directive(Directive::Declare(directive))
                    if self.scope.lookup(&directive.predicate).as_deref() == Some(input) =>
                {
                    Some((directive.columns.as_slice(), directive.span))
                }
                _ => None,
            })
    }

    /// Returns the resolved name of the input that a predicate written in the module names,
    /// or `None` if it names none.
    fn input_of(&self, predicate: &Identifier) -> Option<String> {
        self.scope
            .lookup(predicate)
            .filter(|resolved| self.is_input(resolved))
    }

    /// Places the named arguments of a statement's atoms over the module's inputs at the
    /// columns of the module's declaration of each input,
    /// so that the names are the module's own whatever predicate the input is bound to.
    ///
    /// These are the facts, the atoms of rules, and the atoms of the `where` clauses of
    /// imports.
    /// An atom is placed only if each of its names is declared once,
    /// and the atom of a fact or of a rule head names every column.
    /// Any other atom is left as written, and the check of the module on its own reports it.
    fn place_input_arguments(&self, statement: &mut Statement) {
        let place = |atom: &mut Atom, every_column: bool| {
            let Some(labels) = &atom.labels else {
                return;
            };
            let Some(columns) = self
                .input_of(&atom.predicate)
                .and_then(|input| self.arguments.declared(&input))
            else {
                return;
            };
            if every_column && labels.len() != columns.len() {
                return;
            }

            let names: Vec<Option<String>> =
                columns.iter().map(|column| column.name.clone()).collect();
            if let Some(placed) = placed_arguments(atom, Some(&names)) {
                atom.terms = placed;
                atom.labels = None;
            }
        };

        match statement {
            Statement::Fact(fact) => {
                let mut atom = Atom {
                    predicate: fact.predicate.clone(),
                    terms: std::mem::take(&mut fact.terms),
                    labels: fact.labels.take(),
                    span: fact.span,
                };
                place(&mut atom, true);
                fact.terms = atom.terms;
                fact.labels = atom.labels;
            }
            Statement::Rule(rule) => {
                for atom in &mut rule.head {
                    place(atom, true);
                }
                for literal in &mut rule.body {
                    if let Literal::Positive(atom) | Literal::Negative(atom) = literal {
                        place(atom, false);
                    }
                }
            }
            Statement::Directive(Directive::Import(import)) => {
                for atom in &mut import.bindings {
                    place(atom, false);
                }
            }
            Statement::Directive(_) | Statement::Module(_) => {}
        }
    }

    /// Returns the predicates the module's facts, rule heads, and imports write,
    /// resolved in its own scope.
    fn written(&self) -> HashSet<String> {
        let mut written = HashSet::new();
        let mut write = |predicate: &Identifier| {
            if let Ok(name) = self.scope.resolve(predicate, None) {
                written.insert(name);
            }
        };
        for statement in &self.statements {
            match statement {
                Statement::Fact(fact) => write(&fact.predicate),
                Statement::Rule(rule) => rule.head.iter().for_each(|atom| write(&atom.predicate)),
                Statement::Directive(Directive::Import(import)) => write(&import.predicate),
                _ => {}
            }
        }

        written
    }
}

/// Returns the input predicates a module declares: each resolved in its own scope,
/// and as written, which is how a `@use` binds it.
///
/// A file without `@input` directives is a module without inputs,
/// so any file is usable.
/// Fails for an input that does not resolve, and for an input declared twice.
fn inputs(
    statements: &[Statement],
    scope: &NameScope,
) -> Result<Vec<(String, Identifier)>, Diagnostic> {
    let mut inputs: Vec<(String, Identifier)> = Vec::new();
    for statement in statements {
        let Statement::Directive(Directive::Input(input)) = statement else {
            continue;
        };

        let resolved = scope.resolve(&input.predicate, input.span)?;
        if inputs.iter().any(|(known, _)| *known == resolved) {
            return Err(ModuleError::DuplicateInput {
                predicate: input.predicate.to_string(),
            }
            .at(input.span));
        }

        inputs.push((resolved, input.predicate.clone()));
    }

    Ok(inputs)
}

/// Resolves the query of a SPARQL import of a module in the module's scope:
/// its prefixed names and relative IRIs become the IRIs they stand for,
/// as the module's `@prefix` and `@base` declarations, or the import's `base` option, say.
///
/// The linked program is read in the scope of the using program,
/// whose declarations would otherwise apply to the query instead.
/// A query or a base that is not written as a string or an IRI,
/// but computed from parameters or guards, is left as it is.
/// Fails for a query that does not parse in the module's scope.
fn resolve_sparql_query(statement: &mut Statement, scope: &NameScope) -> Result<(), Diagnostic> {
    let Statement::Directive(Directive::Import(import)) = statement else {
        return Ok(());
    };
    let is_sparql = matches!(
        &import.format,
        Identifier::Bare(name) if FileFormat::from_name(name) == Some(FileFormat::Sparql)
    );
    if !is_sparql {
        return Ok(());
    }

    // The renaming has resolved a base given as a name.
    let base_option = import.options.iter().find(|option| option.name == "base");
    let base = match base_option.map(|option| &option.value) {
        None => scope.base().map(str::to_owned),
        Some(OptionValue::Term(Term {
            kind: TermKind::String(iri) | TermKind::Constant(Identifier::Iri(iri)),
            ..
        })) => Some(iri.clone()),
        Some(_) => return Ok(()),
    };
    let base_span = base_option.map(|option| option.value.span().or(import.span));

    let Some(OptionValue::Term(value)) = import
        .options
        .iter_mut()
        .find(|option| option.name == "query")
        .map(|option| &mut option.value)
    else {
        return Ok(());
    };
    let TermKind::String(text) = &value.kind else {
        return Ok(());
    };

    let prefixes = scope
        .prefixes()
        .iter()
        .map(|(name, iri)| (name.as_str(), iri.as_str()));
    let query = SparqlQuery::parse(text, base.as_deref(), prefixes).map_err(|error| {
        TranslationError::invalid_query(error, value.span.or(import.span), base_span)
    })?;
    value.kind = TermKind::String(query.text().to_owned());

    Ok(())
}

/// Returns a note for a module that lacks what a `@use` asks of it but holds `@module`
/// blocks, one of which the `@use` may have meant.
pub(super) fn holds_blocks(module: &str, block: &str) -> String {
    format!(
        "`{module}` holds `@module` blocks, which are modules of their own, as `{module}::{block}`"
    )
}

/// Returns the input bindings of a `@use`, from each input's resolved name to
/// the predicate it is bound to.
///
/// Fails for a binding of a name that is not an input, for an input bound twice,
/// and for an input left unbound.
fn bindings<'a>(
    directive: &UseDirective,
    inputs: &[(String, Identifier)],
    scope: &NameScope,
    mut blocks: impl Iterator<Item = &'a str>,
) -> Result<HashMap<String, Identifier>, Diagnostic> {
    let mut bindings = HashMap::new();
    for (input, actual) in &directive.bindings {
        let resolved = scope.resolve(input, directive.span)?;
        if !inputs.iter().any(|(known, _)| *known == resolved) {
            let mut problem = ModuleError::NoSuchInput {
                input: input.to_string(),
            }
            .at(directive.span);
            if !inputs.is_empty() {
                problem = problem.with_note(format!(
                    "the module's inputs are: {}",
                    listed(inputs.iter())
                ));
            } else if let Some(block) = blocks.next() {
                problem = problem.with_note(holds_blocks(&directive.module.to_string(), block));
            }

            return Err(problem);
        }
        if bindings.insert(resolved, actual.clone()).is_some() {
            return Err(ModuleError::InputBoundTwice {
                input: input.to_string(),
            }
            .at(directive.span));
        }
    }

    let unbound = inputs
        .iter()
        .filter(|(input, _)| !bindings.contains_key(input))
        .count();
    if unbound > 0 {
        return Err(ModuleError::InputsUnbound {
            count: unbound.into(),
            inputs: listed(
                inputs
                    .iter()
                    .filter(|(input, _)| !bindings.contains_key(input)),
            ),
        }
        .at(directive.span));
    }

    Ok(bindings)
}

/// Returns inputs as a `@use` writes them, quoted for a message.
fn listed<'a>(inputs: impl Iterator<Item = &'a (String, Identifier)>) -> String {
    inputs
        .map(|(_, written)| format!("`{written}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Returns a copy of the statements of the module that `path` leads to among the statements
/// of a file, and the module's scope, which its own `@base` and `@prefix` directives declare:
/// the `@module` block at the end of the path, each block inside the one before,
/// or the file itself for an empty path.
///
/// Fails for a module that declares two different base IRIs, or two different IRIs for one
/// prefix. The directives of the file and the blocks around a block are not the block's.
///
/// # Panics
///
/// Panics if `path` leads to no block (see [block_named]).
pub(super) fn module_at(
    statements: &[Statement],
    path: &[String],
) -> Result<(Vec<Statement>, NameScope), Diagnostic> {
    let mut module = statements;
    for name in path {
        module = &block_named(module, name).statements;
    }
    if let Some(problem) = NameScope::base_and_prefix_conflicts(module)
        .into_iter()
        .next()
    {
        return Err(problem);
    }

    let scope = NameScope::of(module).with_prefixes_around(prefixes_around(statements, path));
    Ok((module.to_vec(), scope))
}

/// Returns the `@prefix` directives of the file and of each block around the block that
/// `path` leads to among the statements of a file, innermost last.
/// An empty path leads to the file itself, which has none around it.
///
/// # Panics
///
/// Panics if `path` leads to no block (see [block_named]).
pub(super) fn prefixes_around(statements: &[Statement], path: &[String]) -> Vec<PrefixDirective> {
    let mut around = Vec::new();
    let mut level = statements;
    for name in path {
        around.extend(level.iter().filter_map(|statement| match statement {
            Statement::Directive(Directive::Prefix(directive)) => Some(directive.clone()),
            _ => None,
        }));
        level = &block_named(level, name).statements;
    }

    around
}

/// Returns the `@module` block of the given name among `statements`.
///
/// # Panics
///
/// Panics if `statements` hold no block of that name.
/// The linker looks a block up only among the statements in which it found the block's name.
pub(super) fn block_named<'a>(statements: &'a [Statement], name: &str) -> &'a ModuleBlock {
    statements
        .iter()
        .find_map(|statement| match statement {
            Statement::Module(block) if block.name == name => Some(block),
            _ => None,
        })
        .expect("a block is looked up where its name was found")
}
