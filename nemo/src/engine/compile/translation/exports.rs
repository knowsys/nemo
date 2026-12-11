//! Export directives: resolving them into export specifications,
//! the specification of an export that no directive declares,
//! and the checks that need every predicate's arity.

#[cfg(feature = "parquet")]
use nemo_io::compression::Compression;
use nemo_io::file_format::FileFormat;
use nemo_physical::diagnostics::Diagnostic;

#[cfg(not(feature = "parquet"))]
use crate::diagnostics::TranslationError;
use crate::{
    analysis::NameScope,
    engine::{
        ExportFormat, ExportSpec,
        compile::translation::{
            Validator,
            options::{
                DirectiveOptions, distinct_options, dsv_directive, named_format, plain_directive,
                rdf_variant,
            },
            unsupported,
        },
        stores::Registered,
    },
    model::{ExportDirective, Span},
};

/// An export directive that the validation resolved into its specification.
#[derive(Clone)]
pub(crate) struct ResolvedExport {
    /// The specification.
    pub(crate) spec: ExportSpec,
    /// The source position of the directive,
    /// at which the checks that need every predicate's arity report.
    pub(crate) span: Option<Span>,
}

impl<'a> Validator<'a> {
    /// Resolves one export directive into its specification.
    ///
    /// The arity checks happen later, in [validate_exports](Self::validate_exports).
    pub(super) fn export_directive(&mut self, export: &ExportDirective) -> Result<(), Diagnostic> {
        let predicate = self.resolve(&export.predicate, export.span)?;
        let format = named_format(&export.format, export.span)?;
        let Some(spec) = self.export_spec(export, predicate, format)? else {
            return Ok(());
        };

        self.exports.push(ResolvedExport {
            spec,
            span: export.span,
        });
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
        distinct_options(&export.options)?;
        let bindings = self.guard_bindings(&export.guards)?;

        // A check accepts what this build cannot write,
        // since the program may be meant for a build that can.
        #[cfg(not(feature = "parquet"))]
        if format == FileFormat::Parquet && self.is_check() {
            return Ok(None);
        }

        spec_with_options(
            predicate,
            format,
            || self.directive_options(format, &export.options, &bindings, false),
            &self.state.scope,
            export.span,
        )
        .map(Some)
    }

    /// Runs the export checks that need every predicate's arity,
    /// as [export_arity_problems] does, and handles their problems.
    pub(super) fn validate_exports(&mut self) -> Result<(), Diagnostic> {
        // An exported predicate is never pruned, so its table's width is its arity.
        let predicates = &*self.stores.predicates;
        let problems = export_arity_problems(&self.exports, &|predicate| {
            predicates
                .get(predicate)
                .map(|&Registered { width, .. }| width)
        });
        for problem in problems {
            self.report_or_fail(problem)?;
        }

        Ok(())
    }
}

/// Returns the specification of an export of `predicate` in `format`,
/// for a directive at `span` in a program with the base IRI and the prefixes of `scope`.
///
/// `options` reads the options that the directive gives,
/// and is called only for a format that this build exports.
pub(crate) fn spec_with_options(
    predicate: String,
    format: FileFormat,
    options: impl FnOnce() -> Result<DirectiveOptions, Diagnostic>,
    scope: &NameScope,
    span: Option<Span>,
) -> Result<ExportSpec, Diagnostic> {
    Ok(match format {
        FileFormat::Csv | FileFormat::Tsv | FileFormat::Dsv => {
            let shape = dsv_directive(format, &options()?, span, false)?;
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
            let shape = plain_directive(format, &options()?, false)?;
            let variant = rdf_variant(format, shape.resource.as_deref(), span)?;

            // The program's own prefixes and base, so that the
            // output abbreviates IRIs as the program does.
            let mut prefixes: Vec<(String, String)> = scope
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
                    base: shape.base.or_else(|| scope.base().map(str::to_owned)),
                    prefixes,
                },
                compression: shape.compression,
                limit: shape.limit,
            }
        }
        FileFormat::Json | FileFormat::Jsonl => {
            let shape = plain_directive(format, &options()?, false)?;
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
        #[cfg(not(feature = "parquet"))]
        FileFormat::Parquet => {
            return Err(TranslationError::FeatureUnavailable {
                what: String::from("a Parquet export"),
                feature: String::from("parquet"),
            }
            .at(span));
        }
        #[cfg(feature = "parquet")]
        FileFormat::Parquet => {
            let shape = plain_directive(format, &options()?, false)?;
            ExportSpec {
                predicate,
                resource: shape.resource,
                format: ExportFormat::Parquet,
                compression: Compression::Plain,
                limit: shape.limit,
            }
        }
        FileFormat::Sparql => {
            return Err(unsupported("exporting to a SPARQL endpoint", span));
        }
    })
}

/// Returns the specification of an export of `predicate` in `format` that gives no options,
/// in a program with the base IRI and the prefixes of `scope`.
pub(crate) fn spec_without_options(
    predicate: String,
    format: FileFormat,
    scope: &NameScope,
) -> Result<ExportSpec, Diagnostic> {
    spec_with_options(
        predicate,
        format,
        || Ok(DirectiveOptions::default()),
        scope,
        None,
    )
}

/// Returns the problems of the exports that need their predicates' arities,
/// which `arity_of` gives, or `None` for a predicate without one
/// (see [arity_problem](ExportSpec::arity_problem)).
pub(crate) fn export_arity_problems(
    exports: &[ResolvedExport],
    arity_of: &dyn Fn(&str) -> Option<usize>,
) -> Vec<Diagnostic> {
    exports
        .iter()
        .filter_map(|export| {
            let arity = arity_of(&export.spec.predicate)?;
            let problem = export.spec.arity_problem(arity)?;
            Some(problem.at(export.span))
        })
        .collect()
}
