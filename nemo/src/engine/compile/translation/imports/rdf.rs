//! RDF imports: resolving a directive, and reading the statements of an RDF serialization
//! into a predicate with three columns, or four for quads.

use std::sync::Arc;

use nemo_io::{
    file_format::{FileFormat, RdfVariant},
    rdf::{RdfBatch, RdfReader, RdfReaderOptions, RdfResource},
};
use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::LabelScope,
    value::{DomainSet, Type, ValueDomain},
};

use crate::engine::compile::{
    layout::ColumnLayout,
    translation::{
        InputReader, Validator,
        imports::{ImportReading, PendingImport, required_resource},
        options::{DirectiveOptions, PlainDirectiveOptions, plain_directive, term_columns},
    },
};

/// Returns the types of the `width` source columns of an RDF import.
///
/// The graph, which comes first in quads, and the subject are IRIs or the nulls of blank
/// nodes.
/// The predicate is an IRI, and the object can be anything.
fn column_types(width: usize) -> Vec<Type> {
    let node = Type::of_domains(DomainSet::IRI.with(ValueDomain::Null));
    let mut types = vec![node; width.saturating_sub(2)];
    types.push(Type::of(ValueDomain::Iri));
    types.push(Type::ANY);
    types
}

/// What reading an RDF import takes.
pub(crate) struct RdfReading {
    /// How the resource is read: its RDF format, its base, and the selection of its rows.
    options: RdfReaderOptions,
    /// The resource that the import reads.
    resource: String,
    /// The number of columns that the import delivers to its table.
    width: usize,
}

/// What the program fixes of an RDF import, before anything is read.
pub(crate) struct RdfShape {
    /// The directive's options.
    pub(crate) directive: PlainDirectiveOptions,
    /// The resource that the import reads.
    pub(crate) resource: String,
    /// The RDF format of the resource.
    pub(crate) variant: RdfVariant,
    /// Per source column, whether the directive's `format` keeps it.
    pub(crate) kept: Vec<bool>,
}

impl RdfShape {
    /// Returns the types of the source columns that a layout of the import keeps.
    fn kept_types(&self, layout: &ColumnLayout) -> Vec<Type> {
        layout
            .source_columns()
            .zip(column_types(self.variant.width()))
            .filter(|&(column, _)| !layout.skips(column))
            .map(|(_, column_type)| column_type)
            .collect()
    }
}

impl Validator<'_> {
    /// Returns what the program fixes of an RDF import, whose directive gives `options`:
    /// its options, its resource, its RDF format, and the columns that it keeps.
    fn rdf_shape(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<RdfShape, Diagnostic> {
        let directive = plain_directive(options, true)?;
        let resource = required_resource(directive.resource.clone(), import)?;
        let variant = self.rdf_variant(import.format, Some(&resource), import.span)?;

        // The directive's `format` keeps or skips source columns,
        // the plan prunes some of the kept ones, and the reader delivers only the rest.
        let kept = term_columns(
            FileFormat::Rdf(Some(variant)),
            directive.formats.as_deref(),
            variant.width(),
            directive.formats_span.or(import.span),
        )?;

        Ok(RdfShape {
            directive,
            resource,
            variant,
            kept,
        })
    }

    /// Resolves one RDF import, whose directive gives `options`:
    /// its options, its kept columns and its table.
    pub(super) fn resolve_rdf(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let shape = self.rdf_shape(import, options)?;
        let layout = self
            .state
            .plan
            .layout(&import.predicate, shape.kept.clone());
        let kept_types = shape.kept_types(&layout);
        let RdfShape {
            directive,
            resource,
            variant,
            ..
        } = shape;
        let mut options = RdfReaderOptions::new(variant);
        options.base = directive.base;
        options.compression = directive.compression;
        options.limit = directive.limit;
        options.selection = self.import_selection(import, &layout)?;
        self.register_import(import, kept_types, &layout)?;

        Ok(ImportReading::Rdf(RdfReading {
            options,
            resource,
            width: layout.delivered_width(),
        }))
    }
}

impl InputReader<'_> {
    /// Returns the label scope of a resource's blank nodes in this translation,
    /// and opens it on first use.
    ///
    /// Every import of the resource in one translation reads the same document,
    /// so the imports agree on its blank nodes.
    /// The next translation reads the resource again, which may have changed in between.
    fn document_scope(&mut self, resource: &str) -> LabelScope {
        if let Some(scope) = self.documents.get(resource) {
            return *scope;
        }

        let scope = self
            .validator
            .stores
            .dictionary
            .fresh_label_scope(&format!("document {resource}"));
        self.documents.insert(resource.to_owned(), scope);
        scope
    }

    /// Reads one resolved RDF import, and adds its statements to its predicate's facts.
    pub(super) fn read_rdf(
        &mut self,
        import: &PendingImport,
        reading: RdfReading,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<(), Diagnostic> {
        let RdfReading {
            options,
            resource,
            width,
        } = reading;
        let reader = RdfReader::new(options).with_blank_node_scope(self.document_scope(&resource));
        let input = self.import_input(import, &resource, fetched);

        // The batch parses the statements on worker threads, and a large line-based resource
        // on several of them.
        let loaded = RdfBatch::new(vec![RdfResource { input, reader }])
            .load(
                self.validator.stores.dictionary,
                self.validator.setup.context,
            )?
            .pop()
            .expect("a batch gives one load per resource");
        self.absorb(
            self.validator.import_table(import),
            width,
            loaded,
            &resource,
            false,
        );
        Ok(())
    }
}
