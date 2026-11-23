//! Export directives: resolving them into export specifications,
//! and the checks that need every predicate's arity.

#[cfg(feature = "parquet")]
use nemo_io::compression::Compression;
use nemo_io::file_format::{FileFormat, RdfVariant};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::TranslationError,
    engine::{
        ExportFormat, ExportSpec,
        compile::translation::{Validator, options::distinct_options, unsupported},
        stores::Registered,
    },
    model::{ExportDirective, Identifier, Span},
};

/// Returns the error for an RDF export whose predicate's arity does not fit the serialization.
///
/// A serialization of triples needs three columns, and one of quads needs four,
/// with the graph first.
pub(crate) fn rdf_export_arity(
    variant: RdfVariant,
    predicate: &str,
    arity: usize,
) -> TranslationError {
    TranslationError::RdfExportArity {
        columns: variant.width().into(),
        layout: String::from(if variant.quads() {
            " (graph, subject, predicate, object)"
        } else {
            " (subject, predicate, object)"
        }),
        predicate: predicate.to_owned(),
        arity: arity.into(),
    }
}

impl<'a> Validator<'a> {
    /// Resolves one export directive into its specification.
    ///
    /// The arity checks happen later, in [validate_exports](Self::validate_exports).
    pub(super) fn export_directive(&mut self, export: &ExportDirective) -> Result<(), Diagnostic> {
        let predicate = self.resolve(&export.predicate, export.span)?;
        let Identifier::Bare(name) = &export.format else {
            return Err(TranslationError::UnknownFormat {
                name: export.format.to_string(),
            }
            .at(export.span));
        };
        let Some(format) = FileFormat::from_name(name) else {
            return Err(TranslationError::UnknownFormat { name: name.clone() }.at(export.span));
        };
        let Some(spec) = self.export_spec(export, predicate, format)? else {
            return Ok(());
        };

        self.export_spans.push(export.span);
        self.exports.push(spec);
        Ok(())
    }

    /// Returns the specification of an export directive in a format,
    /// or `None` for a Parquet export that a check accepts in a build without the `parquet`
    /// feature.
    fn export_spec(
        &self,
        export: &ExportDirective,
        predicate: String,
        format: FileFormat,
    ) -> Result<Option<ExportSpec>, Diagnostic> {
        distinct_options(&export.options, format.name())?;
        let bindings = self.guard_bindings(&export.guards)?;
        let spec = match format {
            FileFormat::Csv | FileFormat::Tsv | FileFormat::Dsv => {
                let shape =
                    self.dsv_directive(format, &export.options, &bindings, export.span, false)?;
                ExportSpec {
                    predicate,
                    resource: shape.resource,
                    format: ExportFormat::Dsv {
                        delimiter: shape.delimiter,
                        extension: shape.extension,
                        formats: shape.formats,
                        columns: shape.columns,
                    },
                    compression: shape.compression,
                    limit: shape.limit,
                }
            }
            FileFormat::Rdf(_) => {
                let shape = self.plain_directive(format, &export.options, &bindings, false)?;
                let variant = self.rdf_variant(format, shape.resource.as_deref(), export.span)?;

                // The program's own prefixes and base, so that the
                // output abbreviates IRIs as the program does.
                let mut prefixes: Vec<(String, String)> = self
                    .state
                    .scope
                    .prefixes()
                    .iter()
                    .map(|(name, iri)| (name.clone(), iri.clone()))
                    .collect();
                prefixes.sort();
                ExportSpec {
                    predicate,
                    resource: shape.resource,
                    format: ExportFormat::Rdf {
                        variant,
                        base: shape
                            .base
                            .or_else(|| self.state.scope.base().map(str::to_owned)),
                        prefixes,
                    },
                    compression: shape.compression,
                    limit: shape.limit,
                }
            }
            FileFormat::Json | FileFormat::Jsonl => {
                let shape = self.plain_directive(format, &export.options, &bindings, false)?;
                ExportSpec {
                    predicate,
                    resource: shape.resource,
                    format: ExportFormat::Json {
                        lines: format == FileFormat::Jsonl,
                        formats: shape.formats,
                        columns: shape.columns,
                    },
                    compression: shape.compression,
                    limit: shape.limit,
                }
            }
            FileFormat::Parquet => {
                // A check accepts what this build cannot write,
                // since the program may be meant for a build that can.
                #[cfg(not(feature = "parquet"))]
                return if self.is_check() {
                    Ok(None)
                } else {
                    Err(TranslationError::FeatureUnavailable {
                        what: String::from("a Parquet export"),
                        feature: String::from("parquet"),
                    }
                    .at(export.span))
                };
                #[cfg(feature = "parquet")]
                {
                    let shape = self.plain_directive(format, &export.options, &bindings, false)?;
                    ExportSpec {
                        predicate,
                        resource: shape.resource,
                        format: ExportFormat::Parquet,
                        compression: Compression::Plain,
                        limit: shape.limit,
                    }
                }
            }
            FileFormat::Sparql => {
                return Err(unsupported("exporting to a SPARQL endpoint", export.span));
            }
        };

        Ok(Some(spec))
    }

    /// Runs the export checks that need every predicate's arity,
    /// as [export_arity_problems] does, and handles their problems.
    pub(super) fn validate_exports(&mut self) -> Result<(), Diagnostic> {
        let predicates = &*self.stores.predicates;
        let problems = export_arity_problems(&self.exports, &self.export_spans, &|predicate| {
            predicates
                .get(predicate)
                .map(|&Registered { arity, .. }| arity)
        });
        for problem in problems {
            self.report_or_fail(problem)?;
        }

        Ok(())
    }
}

/// Returns the problems of the exports that need their predicates' arities,
/// which `arity_of` gives, or `None` for a predicate without one.
///
/// An RDF export needs three columns, or four for quads,
/// and the `format` and `columns` options of a DSV or JSON export must list one format and one
/// name per column.
/// `spans` contains the position of each export directive.
pub(crate) fn export_arity_problems(
    exports: &[ExportSpec],
    spans: &[Option<Span>],
    arity_of: &dyn Fn(&str) -> Option<usize>,
) -> Vec<Diagnostic> {
    let mut problems = Vec::new();
    for (spec, &span) in exports.iter().zip(spans) {
        let Some(arity) = arity_of(&spec.predicate) else {
            continue;
        };

        match &spec.format {
            ExportFormat::Rdf { variant, .. } if arity != variant.width() => {
                problems.push(rdf_export_arity(*variant, &spec.predicate, arity).at(span));
            }
            ExportFormat::Dsv {
                formats: Some(formats),
                ..
            }
            | ExportFormat::Json {
                formats: Some(formats),
                ..
            } if formats.len() != arity => {
                problems.push(
                    TranslationError::ExportFormatArity {
                        predicate: spec.predicate.clone(),
                        declared: formats.len().into(),
                        arity: arity.into(),
                    }
                    .at(span),
                );
            }

            // With formats, the names were counted against them already.
            ExportFormat::Dsv {
                formats: None,
                columns: Some(names),
                ..
            }
            | ExportFormat::Json {
                formats: None,
                columns: Some(names),
                ..
            } if names.len() != arity => {
                problems.push(
                    TranslationError::ColumnNameCount {
                        names: names.len().into(),
                        columns: arity.into(),
                    }
                    .at(span),
                );
            }
            _ => {}
        }
    }

    problems
}
