//! Import directives: resolving the collected imports once every predicate's arity is known,
//! and reading the resolved imports.
//!
//! *Resolving* an import settles what its directive and the program fix of it, without its
//! data: its options, its columns and their types, the condition on its rows, and its table.
//! *Reading* takes what was resolved, and loads the rows of the resource.
//! A run reads the imports that no run has read yet, before it applies any rule.
//! An import whose number of columns the program does not fix is [unsized](UnsizedImport),
//! and is resolved when it is read, once its resource says how wide it is.
//!
//! Each format has its own submodule, and this module has what they share:
//! - opening the bytes registered or fetched under a resource name;
//! - registering the table that an import loads into, and recording its column types;
//! - reporting the rows that a load dropped.
//!
//! [prefetch] gives an import the bytes that were fetched for it,
//! and [options](super::options) reads the directive options.

mod dsv;
mod json;
#[cfg(feature = "parquet")]
mod parquet;
mod prefetch;
mod rdf;
mod sparql;

use std::{
    collections::hash_map::Entry,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_io::{
    compression::Compression,
    file_format::FileFormat,
    load::{Loaded, Resource, RowCounts},
    selection::RowCondition,
    selection::RowSelection,
    value_format::ValueFormat,
};
use nemo_physical::{diagnostics::Diagnostic, function::Outcome, management::TableId, value::Type};

#[cfg(feature = "parquet")]
use self::parquet::{ParquetReading, ParquetShape};
use self::{
    dsv::{DsvReading, DsvShape, PreparedDsv},
    json::{JsonReading, PlainShape},
    rdf::RdfReading,
    sparql::SparqlReading,
};
use crate::{
    analysis::unnamed_source_width,
    diagnostics::{AboutPredicate, AboutResource, TranslationError, TypeError},
    engine::{
        compile::layout::{ColumnLayout, DeliveredColumn, SourceColumn},
        compile::translation::{
            ImportsRead, InputReader, ReadingStop, ValidationStores, Validator,
            exports::{ResolvedExport, export_arity_problems},
            options::{DirectiveOptions, distinct_options, named_format},
        },
        link::directory_of,
        remote::ResourceRequest,
        reports::quote_built_statement,
        stores::Registered,
    },
    model::{
        Atom, DirectiveOption, ImportDirective, Operation, Operator, Span, Statement, Substitution,
        Term, TermKind, Variable, VariableKind, Walk,
    },
    telemetry::EngineEvent,
    values::TypeSyntax,
};

/// One import directive awaiting execution.
#[derive(Clone)]
pub(crate) struct PendingImport {
    /// The resolved predicate that receives the rows.
    pub(crate) predicate: String,
    /// The names of the predicate's columns, if the directive gives them (`q(?x, ?y)`).
    pub(crate) variables: Vec<String>,
    /// The format.
    pub(crate) format: FileFormat,
    /// The format options.
    pub(crate) options: Vec<DirectiveOption>,
    /// The guard bindings.
    pub(crate) guards: Vec<(String, Term)>,
    /// The atoms of the `where` clause, or empty for an import without them.
    pub(crate) bindings: Vec<Atom>,
    /// The conditions of the `where` clause, or empty for an import without them.
    pub(crate) conditions: Vec<Operation>,
    /// Per kept column, whether the import only checks it and does not deliver it
    /// (see [ImportDirective::checked_only]).
    pub(crate) checked_only: Vec<bool>,
    /// The directive's source position.
    pub(crate) span: Option<Span>,
    /// The position of the directive among the translated statements,
    /// by which its remote resource is fetched, if it reads one.
    pub(crate) statement: usize,
    /// Whether the import reads nothing: a run read its data already,
    /// or the fetch of its resource failed under `on_error: warn`.
    ///
    /// Its options are still validated and its predicate is registered.
    pub(crate) reads_nothing: bool,
    /// The rule index reserved for the fetch rule of an import with atoms in its `where`
    /// clause.
    pub(crate) rule_index: usize,
}

impl PendingImport {
    /// Returns the layout of the import, whose directive keeps the source columns `kept`.
    pub(crate) fn layout(&self, kept: Vec<bool>) -> ColumnLayout {
        let checked = (!self.checked_only.is_empty()).then_some(self.checked_only.as_slice());
        ColumnLayout::new(kept, checked)
    }
}

/// An import as its directive and the program fix it, before any of its data is read.
#[derive(Clone)]
pub(crate) struct ResolvedImport {
    /// The directive.
    pub(crate) import: PendingImport,
    /// The options that the directive gives, read once.
    pub(crate) options: DirectiveOptions,
    /// What reading the import takes.
    pub(crate) reading: ImportReading,
    /// The request for the import's resource, if it is remote and read before the run
    /// applies any rule.
    pub(crate) request: Option<ResourceRequest>,
}

impl ResolvedImport {
    /// Returns the name under which bytes registered through
    /// [set_resource](crate::engine::Engine::set_resource) serve the import,
    /// or `None` for an import that reads no resource.
    pub(crate) fn resource_name(&self) -> Option<String> {
        match &self.reading {
            ImportReading::Sparql(reading) => Some(reading.spec().resource()),
            _ => self.options.resource().map(str::to_owned),
        }
    }

    /// Returns whether the import reads a file by a relative path,
    /// which is resolved against the [import directory](crate::engine::Engine::set_import_directory)
    /// if one is set.
    ///
    /// The empty resource, which stands for standard input, and a URL are not paths.
    pub(crate) fn reads_relative_path(&self) -> bool {
        if self.import.format == FileFormat::Sparql {
            return false;
        }

        self.options.resource().is_some_and(|resource| {
            !resource.is_empty()
                && !nemo_io::remote::Request::is_remote(resource)
                && Path::new(resource).is_relative()
        })
    }
}

/// What reading a resolved import takes.
#[derive(Clone)]
pub(crate) enum ImportReading {
    /// Nothing is read before the run applies its rules:
    /// a run read the import's rows already, or the import fetches them in its rule
    /// applications.
    Nothing,
    /// The program does not fix the import's number of columns, so its resource does.
    Unsized(UnsizedImport),
    /// The rows of a DSV resource.
    Dsv(DsvReading),
    /// The records of a JSON resource.
    Json(JsonReading),
    /// The statements of an RDF resource.
    Rdf(RdfReading),
    /// The solutions of a SPARQL query, fetched before the run applies any rule.
    Sparql(Box<SparqlReading>),
    /// The rows of a Parquet resource.
    #[cfg(feature = "parquet")]
    Parquet(ParquetReading),
}

/// What the program fixes of an import whose number of columns it does not fix.
///
/// Neither the directive, nor a declaration, nor another use of the predicate gives the number,
/// so it is read from the resource.
#[derive(Clone)]
pub(crate) enum UnsizedImport {
    /// A DSV import, whose resource's first row has the number of columns.
    Dsv(DsvShape),
    /// A JSON import, whose resource's first record has the number of columns.
    Json(PlainShape),
    /// A Parquet import, whose resource's schema has the number of columns.
    #[cfg(feature = "parquet")]
    Parquet(ParquetShape),
}

/// The rows that a reader dropped from one resource, which are reported as warnings:
/// one for the malformed rows, and one for the rows with a missing value.
pub(crate) struct DroppedRows<'a> {
    /// The name of the resource.
    pub(crate) resource: &'a str,
    /// The counts of the load.
    pub(crate) counts: &'a RowCounts,
    /// Whether a marker on a column's format can admit the missing values.
    pub(crate) marker: bool,
}

impl DroppedRows<'_> {
    /// Adds warnings about the dropped rows to the engine's reports, if there are any.
    pub(crate) fn report(&self, stores: &mut ValidationStores<'_>) {
        let first = |line: Option<u64>| line.map(|line| format!("the first one is on line {line}"));

        if self.counts.malformed > 0 {
            let mut warning = TranslationError::MalformedRows {
                count: self.counts.malformed.into(),
                resource: self.resource.to_owned(),
            }
            .diagnostic()
            .with_resource(self.resource.to_owned());
            if let Some(note) = first(self.counts.first_malformed) {
                warning = warning.with_note(note);
            }

            stores.report(warning);
        }

        if self.counts.missing > 0 {
            let mut warning = TranslationError::MissingValueRows {
                count: self.counts.missing.into(),
                resource: self.resource.to_owned(),
            }
            .diagnostic()
            .with_resource(self.resource.to_owned());
            if let Some(note) = first(self.counts.first_missing) {
                warning = warning.with_note(note);
            }
            if self.marker {
                warning = warning.with_hint(
                    "to read a missing value as a null, write a `?` after the column's format, \
                     as in `format: (int?, string)`",
                );
            }

            stores.report(warning);
        }
    }
}

/// What the name of a [column variable](column_variable) begins with.
///
/// It contains a space, which no variable written in a program can,
/// so a column variable collides with no variable of an import.
const COLUMN_PREFIX: &str = "column ";

/// Returns the variable that stands for a delivered column in an import's condition.
pub(crate) fn column_variable(column: DeliveredColumn) -> Term {
    let index = column.index();
    Term::variable(Variable::universal(format!("{COLUMN_PREFIX}{index}")))
}

/// Returns the delivered column that a [column variable](column_variable) stands for,
/// or `None` for any other variable.
pub(crate) fn column_position(variable: &Variable) -> Option<DeliveredColumn> {
    let index = variable.name.strip_prefix(COLUMN_PREFIX)?.parse().ok()?;
    Some(DeliveredColumn::new(index))
}

/// Returns the conjunction of the conditions, or `None` if there are none.
fn conjoin(conditions: Vec<Operation>) -> Option<Operation> {
    let mut conditions = conditions.into_iter();
    let first = conditions.next()?;

    Some(conditions.fold(first, |left, right| {
        Operation::new(
            Operator::And,
            vec![
                Term::new(TermKind::Operation(left)),
                Term::new(TermKind::Operation(right)),
            ],
        )
    }))
}

/// Returns the name under which a source of registered or fetched bytes is reported:
/// the resource name, or `<stdin>` for the empty name, which stands for standard input.
fn source_name(resource: &str) -> String {
    if resource.is_empty() {
        String::from("<stdin>")
    } else {
        resource.to_owned()
    }
}

/// Returns the resource that an import names, or fails if it names none.
///
/// Every format except SPARQL needs a resource.
fn required_resource(
    resource: Option<String>,
    import: &PendingImport,
) -> Result<String, Diagnostic> {
    resource.ok_or_else(|| {
        TranslationError::OptionMissing {
            format: import.format.name().to_owned(),
            option: String::from("resource"),
        }
        .at(import.span)
    })
}

impl<'a> Validator<'a> {
    /// Returns the pending import that an import directive describes,
    /// with its predicate resolved and its format known.
    ///
    /// The import is executed once every arity is known.
    /// `index` is the directive's position among the statements, and `rule_index` is the rule
    /// index reserved for the fetch rule of an import with atoms in its `where` clause.
    pub(super) fn pending_import(
        &self,
        import: &ImportDirective,
        index: usize,
        rule_index: usize,
    ) -> Result<PendingImport, Diagnostic> {
        let predicate = self.resolve(&import.predicate, import.span)?;

        let format = named_format(&import.format, import.span)?;
        distinct_options(&import.options)?;

        // The conditions read the columns that the import names, which needs no width,
        // so a check finds a condition on a column without a name, too.
        for condition in &import.conditions {
            let unknown = condition.variables().into_iter().find(|variable| {
                variable.kind == VariableKind::Universal
                    && !import.variables.contains(&variable.name)
            });
            if let Some(variable) = unknown {
                return Err(TranslationError::BindingVariableUnknown {
                    variable: variable.name.clone(),
                }
                .at(condition.span.or(import.span)));
            }
        }

        Ok(PendingImport {
            predicate,
            variables: import.variables.clone(),
            format,
            options: import.options.clone(),
            guards: import.guards.clone(),
            bindings: import.bindings.clone(),
            conditions: import.conditions.clone(),
            checked_only: import.checked_only.clone(),
            span: import.span,
            statement: index,
            reads_nothing: self.is_preloaded(index),
            rule_index,
        })
    }

    /// Resolves the collected imports, in directive order, without reading their data.
    ///
    /// Every import passes the checks of its directive, and gets its table, unless it is
    /// [unsized](UnsizedImport), and the request for its resource if that is remote.
    /// An import whose directive has a problem is left out.
    /// `statements` are the statements translated,
    /// so that the problem of a directive built in code quotes the directive.
    pub(super) fn resolve_imports(
        &mut self,
        statements: &[&Statement],
    ) -> Result<Vec<ResolvedImport>, Diagnostic> {
        let imports = std::mem::take(&mut self.imports);
        let mut resolved = Vec::with_capacity(imports.len());
        for import in imports {
            let directive = statements[import.statement];
            match self.resolve_import(import) {
                Ok(import) => resolved.push(import),
                Err(problem) => {
                    let problem = quote_built_statement(problem, directive.span(), directive);
                    self.report_or_fail(problem)?;
                }
            }
        }

        Ok(resolved)
    }

    /// Resolves one import: passes the checks of every import, reads the options of its
    /// directive, passes the checks of its format,
    /// and gets the request for its resource if that is remote.
    fn resolve_import(&mut self, import: PendingImport) -> Result<ResolvedImport, Diagnostic> {
        self.admissible(&import)?;
        let options = self.import_options(&import)?;
        let reading = match import.format {
            FileFormat::Rdf(_) => self.resolve_rdf(&import, &options),
            FileFormat::Json | FileFormat::Jsonl => self.resolve_json(&import, &options),
            FileFormat::Sparql => self.resolve_sparql(&import, &options),
            FileFormat::Parquet => self.resolve_parquet(&import, &options),
            FileFormat::Csv | FileFormat::Tsv | FileFormat::Dsv => {
                self.resolve_dsv(&import, &options)
            }
        }?;
        let request = self.import_request(&import, &options, &reading);

        Ok(ResolvedImport {
            import,
            options,
            reading,
            request,
        })
    }

    /// Reads the options that an import's directive gives, with its guard bindings in scope.
    ///
    /// A build without the `parquet` feature reads no option of a Parquet import
    /// (see [resolve_parquet](Self::resolve_parquet)).
    fn import_options(&self, import: &PendingImport) -> Result<DirectiveOptions, Diagnostic> {
        #[cfg(not(feature = "parquet"))]
        if import.format == FileFormat::Parquet {
            return Ok(DirectiveOptions::default());
        }

        let bindings = self.guard_bindings(&import.guards)?;
        self.directive_options(import.format, &import.options, &bindings, true)
    }

    /// Marks the predicates of the unsized imports among `imports` as open.
    ///
    /// Such a predicate is unregistered, and its data could be any value,
    /// until a run reads an import of it whose resource gives its number of columns.
    pub(super) fn open_unsized(&mut self, imports: &[ResolvedImport]) {
        for ResolvedImport {
            import, reading, ..
        } in imports
        {
            if matches!(reading, ImportReading::Unsized(_)) {
                self.state.open.insert(import.predicate.clone());
            }
        }
    }

    /// Returns the number of source columns of an import whose directive names none
    /// (see [unnamed_source_width]),
    /// or `None` if the number of arguments of its predicate is not known yet.
    ///
    /// The statements of the program fix that number
    /// (see [PredicateArguments](crate::analysis::PredicateArguments)),
    /// or else the table that the engine registered for the predicate,
    /// such as for the rows of an earlier import of it.
    pub(super) fn unnamed_import_width(&self, import: &PendingImport) -> Option<usize> {
        let arity = self.state.arguments.arity(&import.predicate).or_else(|| {
            let &Registered { width, .. } = self.stores.predicates.get(&import.predicate)?;
            Some(width)
        })?;

        Some(unnamed_source_width(arity, &import.checked_only))
    }

    /// Returns the table that resolving an import registered for its predicate.
    pub(super) fn import_table(&self, import: &PendingImport) -> TableId {
        self.stores
            .predicates
            .get(&import.predicate)
            .expect("resolving an import registers its predicate")
            .table
    }

    /// Returns an error for a Parquet import in a build without the `parquet` feature,
    /// rather than misreading it.
    ///
    /// A check accepts the import and marks its predicate open, with its options unread,
    /// since the program may be meant for a build that can validate it.
    #[cfg(not(feature = "parquet"))]
    fn resolve_parquet(
        &mut self,
        import: &PendingImport,
        _options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        if self.is_check() {
            self.state.open.insert(import.predicate.clone());
            return Ok(ImportReading::Nothing);
        }

        Err(TranslationError::FeatureUnavailable {
            what: String::from("a Parquet import"),
            feature: String::from("parquet"),
        }
        .at(import.span))
    }

    /// Registers the table that an import loads into, and records the types of its delivered
    /// columns.
    ///
    /// `kept_types` contains the type that the reader produces for each kept column.
    /// The recorded types are narrowed to the rows that the conditions of the import's `where`
    /// clause keep, and the types are checked against the predicate's declaration,
    /// which declares the delivered columns.
    fn register_import(
        &mut self,
        import: &PendingImport,
        kept_types: Vec<Type>,
        layout: &ColumnLayout,
    ) -> Result<TableId, Diagnostic> {
        let table = self.table_named(
            import.predicate.clone(),
            layout.delivered_width(),
            import.span,
        )?;
        let delivered = self.narrowed_by_conditions(import, layout, layout.deliver(kept_types))?;
        self.check_import_declaration(import, &delivered)?;
        self.seed(table, &delivered);
        Ok(table)
    }

    /// Runs the checks that every import passes before its format's own.
    ///
    /// - A `@use` of the program binds an `@input` predicate,
    ///   so importing into it is an error.
    /// - The atoms of a `where` clause bind the variables of a SPARQL query's projection,
    ///   so they are an error in an import of any other format.
    fn admissible(&self, import: &PendingImport) -> Result<(), Diagnostic> {
        if self.state.inputs.contains(&import.predicate) {
            return Err(TranslationError::ImportIntoInput {
                predicate: import.predicate.clone(),
            }
            .at(import.span));
        }
        if import.format != FileFormat::Sparql && !import.bindings.is_empty() {
            let mut problem = TranslationError::BindingsOnFormat {
                format: import.format.to_string(),
            }
            .at(import.bindings[0].span.or(import.span));

            // An atom named like a builtin in another case, as `isinteger(?x)`,
            // is probably meant to be a condition.
            let hint = import
                .bindings
                .iter()
                .find_map(|atom| match &atom.predicate {
                    crate::model::Identifier::Bare(name) => {
                        crate::engine::compile::types::builtin_predicate_hint(name)
                    }
                    _ => None,
                });
            if let Some(hint) = hint {
                problem = problem.with_hint(hint);
            }

            return Err(problem);
        }

        Ok(())
    }

    /// Returns the conjunction of the conditions of an import's `where` clause,
    /// or `None` if it has none.
    ///
    /// The import's variables name its source columns, one each,
    /// and a condition may read only the delivered ones.
    /// In the returned condition, delivered column `N` is the variable `column N`.
    /// Fails if the import names another number of columns than its source has,
    /// or names a column twice, or if a condition reads an unknown variable or a skipped
    /// column.
    fn own_condition(
        &self,
        import: &PendingImport,
        layout: &ColumnLayout,
    ) -> Result<Option<Operation>, Diagnostic> {
        let named = !import.variables.is_empty();
        if (named || !import.conditions.is_empty())
            && import.variables.len() != layout.source_width()
        {
            return Err(TranslationError::ImportColumnCount {
                declared: import.variables.len().into(),
                arity: layout.source_width().into(),
            }
            .at(import.span)
            .with_hint("name every column after the predicate: `@import q(?x, ?y) from …`"));
        }

        for (position, name) in import.variables.iter().enumerate() {
            if import.variables[..position].contains(name) {
                return Err(TranslationError::DuplicateColumnVariable {
                    variable: name.clone(),
                }
                .at(import.span));
            }
        }

        if import.conditions.is_empty() {
            return Ok(None);
        }

        let mut columns: Vec<(Variable, Term)> = Vec::new();
        for (source, name) in layout.source_columns().zip(&import.variables) {
            if let Some(delivered) = layout.delivered_source(source) {
                columns.push((Variable::universal(name), column_variable(delivered)));
            }
        }

        let substitution: Substitution = columns.into_iter().collect();
        let mut conditions = Vec::with_capacity(import.conditions.len());
        for condition in &import.conditions {
            for variable in condition.variables() {
                if variable.kind != VariableKind::Universal {
                    continue;
                }

                let span = condition.span.or(import.span);
                let source = import
                    .variables
                    .iter()
                    .position(|name| *name == variable.name)
                    .map(SourceColumn::new)
                    .expect("a pending import's conditions read the columns that it names");
                if layout.delivered_source(source).is_none() {
                    assert!(
                        layout.skips(source),
                        "the projection pass keeps the columns an import's conditions read"
                    );
                    return Err(TranslationError::ConditionOnSkippedColumn {
                        variable: variable.name.clone(),
                    }
                    .at(span));
                }
            }

            let mut condition = condition.clone();
            substitution.apply(&mut condition);
            conditions.push(condition);
        }

        Ok(conjoin(conditions))
    }

    /// Checks the types that an import can write against the predicate's declaration,
    /// with one type per delivered column in `checked`.
    ///
    /// The formats give the type of what an import reads, and no row is checked as it is
    /// loaded.
    /// So a column whose format can produce a value outside its declared type is an error.
    fn check_import_declaration(
        &self,
        import: &PendingImport,
        checked: &[Type],
    ) -> Result<(), Diagnostic> {
        let predicate = import.predicate.as_str();
        if let Some(declaration) = self.state.declarations.get(predicate) {
            // The declaration and the checked types are indexed by the delivered columns.
            for (column, (column_type, declared)) in
                checked.iter().zip(&declaration.types).enumerate()
            {
                if !column_type.is_subset(declared, &self.state.referenced_types) {
                    let kind = TypeSyntax::of(column_type).to_string();
                    let declared_syntax = TypeSyntax::of(declared).to_string();

                    // Only a DSV format can read a column in a chosen format,
                    // and only some types have a format of their name.
                    let elsewhere = "import into a predicate without a declaration and copy the \
                                     values you need with a rule";
                    let hint = if !import.format.is_dsv() {
                        format!("declare the argument as {kind}, or {elsewhere}")
                    } else if ValueFormat::from_name(&declared_syntax).is_some() {
                        format!(
                            "give the column the format `{declared_syntax}` with the `format` \
                             option, or {elsewhere}"
                        )
                    } else {
                        format!(
                            "give the column a format that reads only values of the declared \
                             type, or {elsewhere}"
                        )
                    };
                    return Err(TypeError::ImportOutsideDeclaration {
                        kind,
                        predicate: predicate.to_owned(),
                        column: column + 1,
                        declared: declared_syntax,
                    }
                    .at(import.span)
                    .with_hint(hint)
                    .with_predicate(predicate.to_owned()));
                }
            }
        }

        Ok(())
    }

    /// Returns `column_types`, the types of an import's delivered columns,
    /// narrowed to the rows that the conditions of its `where` clause keep.
    fn narrowed_by_conditions(
        &self,
        import: &PendingImport,
        layout: &ColumnLayout,
        mut column_types: Vec<Type>,
    ) -> Result<Vec<Type>, Diagnostic> {
        let Some(condition) = self.own_condition(import, layout)? else {
            return Ok(column_types);
        };

        let (inputs, program) = self.condition(&condition)?;
        let read: Vec<Type> = inputs
            .iter()
            .map(|&column| column_types[column].clone())
            .collect();
        let narrowed = program.narrow(&read, &self.state.referenced_types, &Outcome::Holds);
        for (&column, narrowed) in inputs.iter().zip(narrowed) {
            column_types[column] = column_types[column].intersect(&narrowed);
        }

        Ok(column_types)
    }

    /// Returns the condition that an import's rows must satisfy, over its delivered columns,
    /// or `None` if there is none.
    ///
    /// It is the conjunction of the conditions of the import's `where` clause.
    /// It is returned both as written and compiled to a row filter.
    pub(super) fn import_condition(
        &self,
        import: &PendingImport,
        layout: &ColumnLayout,
    ) -> Result<Option<(Operation, RowCondition)>, Diagnostic> {
        let Some(condition) = self.own_condition(import, layout)? else {
            return Ok(None);
        };

        let (inputs, program) = self.condition(&condition)?;
        Ok(Some((condition, RowCondition::new(inputs, program))))
    }

    /// Returns the selection of an import under a layout: its delivered columns,
    /// and the rows that satisfy its [import_condition](Self::import_condition).
    pub(super) fn import_selection(
        &self,
        import: &PendingImport,
        layout: &ColumnLayout,
    ) -> Result<RowSelection, Diagnostic> {
        let mut selection = layout.selection();
        selection.condition = self
            .import_condition(import, layout)?
            .map(|(_, filter)| filter);
        Ok(selection)
    }
}

/// A predicate that an unsized import registered once its resource gave its number of columns.
///
/// The compiled program has no column types for it, since no fact, rule or declaration
/// mentions it.
pub(crate) struct SizedPredicate {
    /// The resolved name of the predicate.
    pub(crate) predicate: String,
    /// The predicate's table.
    pub(crate) table: TableId,
    /// The types of the predicate's columns, which the formats of its imports give.
    pub(crate) column_types: Vec<Type>,
}

/// An unsized import, resolved with the number of columns of its resource.
struct SizedImport {
    /// How the import reads its resource.
    reading: ImportReading,
    /// Whether resolving the import registered its predicate, which nothing had registered.
    registers_predicate: bool,
}

impl InputReader<'_> {
    /// Reads imports that no run has read yet, in directive order,
    /// the DSV imports as one batch after the others.
    ///
    /// The rows are read in the formats of their columns.
    /// Malformed rows are skipped, counted and reported.
    /// The rows of each import that was read whole are returned apart,
    /// so that a later run can read the imports that this reading did not.
    /// The reading stops at the first import that fails, which fails the whole batch for a
    /// DSV import, and before an import or the batch once `cancelled` returns true.
    ///
    /// An unsized import is resolved first, with the number of columns of its resource,
    /// and a predicate that it registers must fit the `exports`.
    pub(crate) fn read_unread(
        &mut self,
        imports: &[ResolvedImport],
        exports: &[ResolvedExport],
        cancelled: &dyn Fn() -> bool,
    ) -> ImportsRead {
        let mut read = ImportsRead::default();
        let mut sized = Vec::new();
        let mut batch = Vec::new();
        let mut stop = None;
        for resolved in imports {
            if cancelled() {
                stop = Some(ReadingStop::Cancelled);
                break;
            }

            // What reading an import reports belongs to the import.
            let statement = resolved.import.statement;
            let mark = self.validator.stores.reports.mark();
            let outcome = self.read_import(resolved.clone(), exports, &mut sized);
            self.validator.stores.reports.own_since(mark, statement);
            match outcome {
                Ok(Some(prepared)) => batch.push((statement, prepared)),
                Ok(None) => read
                    .read
                    .push((statement, std::mem::take(&mut self.validator.facts))),
                Err(problem) => {
                    stop = Some(ReadingStop::Failed(problem));
                    break;
                }
            }
        }

        if stop.is_none() && !batch.is_empty() {
            if cancelled() {
                stop = Some(ReadingStop::Cancelled);
            } else {
                match self.load_dsv_batch(batch) {
                    Ok(rows) => read.read.extend(rows),
                    Err(problem) => stop = Some(ReadingStop::Failed(problem)),
                }
            }
        }

        self.validator.facts.clear();
        let inputs = self.validator.analysis_inputs();
        read.sized = sized
            .into_iter()
            .map(|predicate| {
                let table = self.validator.stores.predicates[&predicate].table;
                let column_types = inputs.input_column_types(&predicate);
                SizedPredicate {
                    predicate,
                    table,
                    column_types,
                }
            })
            .collect();
        read.stop = stop;
        read
    }

    /// Reads one import, and returns a DSV import prepared for the
    /// [batched load](Self::load_dsv_batch) instead of reading it.
    ///
    /// `sized` receives the predicate that an unsized import registers.
    fn read_import(
        &mut self,
        resolved: ResolvedImport,
        exports: &[ResolvedExport],
        sized: &mut Vec<String>,
    ) -> Result<Option<PreparedDsv>, Diagnostic> {
        let ResolvedImport {
            mut import,
            options,
            reading,
            request,
        } = resolved;
        let fetched = self.fetched_bytes(&mut import, &options, request.as_ref())?;
        let reading = match reading {
            ImportReading::Unsized(shape) => {
                let SizedImport {
                    reading,
                    registers_predicate,
                } = self.size_import(&import, shape, fetched.as_ref())?;
                if registers_predicate {
                    sized.push(import.predicate.clone());
                    self.check_sized_exports(&import.predicate, exports)?;
                }

                reading
            }
            reading => reading,
        };

        if import.reads_nothing {
            return Ok(None);
        }

        match reading {
            ImportReading::Nothing => {}
            ImportReading::Unsized(_) => {
                unreachable!("an unsized import was resolved with its resource's width")
            }
            ImportReading::Dsv(reading) => {
                return Ok(Some(self.dsv_source(&import, reading, fetched)?));
            }
            ImportReading::Json(reading) => self.read_json(&import, reading, fetched)?,
            ImportReading::Rdf(reading) => self.read_rdf(&import, reading, fetched)?,
            ImportReading::Sparql(reading) => self.read_sparql(&import, *reading, fetched)?,
            #[cfg(feature = "parquet")]
            ImportReading::Parquet(reading) => self.read_parquet(&import, reading, fetched)?,
        }

        Ok(None)
    }

    /// Fails for an export that does not fit a predicate that an unsized import registered.
    ///
    /// No fact, rule or declaration mentions such a predicate.
    /// So its columns hold what its imports deliver, and only its exports depend on its
    /// number of columns.
    fn check_sized_exports(
        &self,
        predicate: &str,
        exports: &[ResolvedExport],
    ) -> Result<(), Diagnostic> {
        // An exported predicate is never pruned, so its table's width is its arity.
        let width = self.validator.stores.predicates[predicate].width;
        let arity_of = |name: &str| (name == predicate).then_some(width);
        match export_arity_problems(exports, &arity_of).into_iter().next() {
            Some(problem) => Err(problem),
            None => Ok(()),
        }
    }

    /// Resolves an unsized import with the number of columns that its resource has,
    /// or that its predicate has if an import read before it registered the predicate.
    ///
    /// The predicate is then no longer open.
    /// A resource without rows gives no number.
    /// The predicate then stays unregistered and open, and nothing is read.
    /// A problem of the directive that depends on the number of columns is found here.
    fn size_import(
        &mut self,
        import: &PendingImport,
        shape: UnsizedImport,
        fetched: Option<&Arc<[u8]>>,
    ) -> Result<SizedImport, Diagnostic> {
        let registered = self
            .validator
            .stores
            .predicates
            .contains_key(&import.predicate);
        let known = self.validator.unnamed_import_width(import);
        let reading = match shape {
            UnsizedImport::Dsv(shape) => match known {
                Some(width) => Some(self.validator.sized_dsv(import, shape, width)?),
                None => match self.sniff_dsv(import, &shape, fetched)? {
                    Some(width) => Some(self.validator.sized_dsv(import, shape, width)?),
                    None => None,
                },
            },
            UnsizedImport::Json(shape) => match known {
                Some(width) => Some(self.validator.sized_json(import, shape, width)?),
                None => match self.sniff_json(import, &shape, fetched)? {
                    Some(width) => Some(self.validator.sized_json(import, shape, width)?),
                    None => None,
                },
            },
            #[cfg(feature = "parquet")]
            UnsizedImport::Parquet(shape) => {
                let width = match known {
                    Some(width) => width,
                    None => self.sniff_parquet(import, &shape, fetched)?,
                };
                Some(self.validator.sized_parquet(import, shape, width)?)
            }
        };

        // Resolving the import with a number of columns registers its predicate.
        let registers_predicate = !registered && reading.is_some();
        let open = &mut self.validator.state.open;
        let reading = match reading {
            Some(reading) => {
                open.remove(&import.predicate);
                reading
            }
            None => {
                open.insert(import.predicate.clone());
                ImportReading::Nothing
            }
        };
        Ok(SizedImport {
            reading,
            registers_predicate,
        })
    }

    /// Returns the path of the file that a resource names, for a directive at `span`.
    ///
    /// A relative resource is relative to the engine's import directory if one is set.
    /// Otherwise it is relative to the directory of the file that contains the directive,
    /// or to the working directory for a directive without a file.
    ///
    /// Fails with [NoSuchResource](TranslationError::NoSuchResource) if the engine reads no
    /// files.
    pub(super) fn resource_path(
        &self,
        span: Option<Span>,
        resource: &str,
    ) -> Result<PathBuf, Diagnostic> {
        if self.reading.forbids_files {
            return Err(TranslationError::NoSuchResource {
                resource: source_name(resource),
            }
            .at(span));
        }

        let directory = match self.reading.import_directory {
            Some(directory) => directory.to_path_buf(),
            None => span
                .and_then(|span| self.validator.stores.sources.file_name(span.file))
                .map_or_else(|| PathBuf::from("."), |name| directory_of(Path::new(name))),
        };

        // A resource in the working directory keeps the name it was written with,
        // which is how diagnostics name it.
        if directory.as_path() == Path::new(".") {
            return Ok(PathBuf::from(resource));
        }

        Ok(directory.join(resource))
    }

    /// Returns the bytes registered under a resource name, opened as a stream,
    /// or `None` if no bytes are registered under it.
    ///
    /// The stream is decompressed according to `compression` and the name.
    fn registered_stream(&self, resource: &str, compression: Compression) -> Option<Box<dyn Read>> {
        self.validator
            .setup
            .resources
            .get(resource)
            .map(|bytes| compression.open_bytes(bytes.clone(), resource))
    }

    /// Returns the bytes that an import reads, opened as a stream,
    /// if they are registered under the resource name or were `fetched`,
    /// and `None` for a file.
    fn source_stream(
        &self,
        resource: &str,
        compression: Compression,
        fetched: Option<Arc<[u8]>>,
    ) -> Option<Box<dyn Read>> {
        self.registered_stream(resource, compression)
            .or_else(|| fetched.map(|bytes| compression.open_bytes(bytes, resource)))
    }

    /// Returns where an import reads the bytes of its resource:
    /// the bytes registered under the resource name, or else the `fetched` bytes,
    /// or else the file of that name.
    ///
    /// Fails if there are no such bytes and the engine reads no files.
    fn import_input(
        &self,
        import: &PendingImport,
        resource: &str,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<Resource, Diagnostic> {
        match self
            .validator
            .setup
            .resources
            .get(resource)
            .cloned()
            .or(fetched)
        {
            Some(bytes) => Ok(Resource::Bytes {
                name: source_name(resource),
                bytes,
            }),
            None => Ok(Resource::Path(self.resource_path(import.span, resource)?)),
        }
    }

    /// Adds a load's rows to a table's fact buffer, and reports the rows that the load dropped.
    ///
    /// `marker` says whether a marker on a column's format can admit the resource's missing
    /// values, which the warning about them then suggests.
    fn absorb(
        &mut self,
        table: TableId,
        width: usize,
        loaded: Loaded,
        resource: &str,
        marker: bool,
    ) {
        DroppedRows {
            resource,
            counts: &loaded.counts,
            marker,
        }
        .report(&mut self.validator.stores);
        self.reading.errors.absorb(&loaded.counts.errors);
        tracing::debug!(resource, rows = loaded.rows.len(), counts = ?loaded.counts, "import read");
        if self.reading.telemetry.enabled() {
            self.reading.telemetry.record(&EngineEvent::Imported {
                resource: resource.to_owned(),
                rows: loaded.rows.len() as u64,
            });
        }

        debug_assert_eq!(
            loaded.rows.arity(),
            width,
            "a load has as many columns as its table"
        );

        // The first rows that a table receives become its fact buffer as they are,
        // and later rows are added to it.
        match self.validator.facts.entry(table) {
            Entry::Vacant(entry) => {
                entry.insert(loaded.rows);
            }
            Entry::Occupied(mut entry) => {
                let buffer = entry.get_mut();
                for index in 0..loaded.rows.len() {
                    buffer.push_row(loaded.rows.row(index));
                }
            }
        }
    }
}
