//! SPARQL imports: loading a query's solutions into a predicate with one column per projected
//! variable.
//!
//! An import without atoms in its `where` clause is fetched at load time.
//! A *bound import*, one with atoms in its `where` clause,
//! is fetched during reasoning by its fetch rule (`fetch`).
//! The import's condition is added to the query as far as it has a SPARQL form (`condition`).

mod condition;
mod fetch;

use std::sync::Arc;

use nemo_io::{
    remote::Request,
    selection::RowSelection,
    sparql::{
        DEFAULT_QUERY, QueryError, QueryShape, SparqlQuery, SparqlReader,
        spargebra::algebra::Expression,
    },
};
use nemo_physical::{diagnostics::Diagnostic, value::Type};

use crate::{
    diagnostics::{AboutPredicate, AboutResource, TranslationError},
    engine::compile::{
        layout::ColumnLayout,
        translation::{
            InputReader, Validator,
            imports::{ImportReading, PendingImport},
            options::{DirectiveOptions, given, term_columns, value_span},
            validator::FetchRule,
        },
    },
    model::{OnError, Operation},
};

/// The resolved options of a SPARQL import.
pub(super) struct SparqlImportSpec {
    /// The endpoint URL.
    pub(super) endpoint: String,
    /// The validated query to send,
    /// with the import's condition added as far as it has a SPARQL form.
    pub(super) query: SparqlQuery,
    /// The query text as the directive writes it, without the import's condition,
    /// preceded by a `BASE` clause if a base IRI applies to it.
    ///
    /// The import's resource is named after it,
    /// so that the solutions added through
    /// [add_resource](crate::engine::Engine::add_resource) and the load that reads them agree
    /// on the name.
    /// The parsed query cannot give the name, since parsing names some variables and blank
    /// nodes at random.
    pub(super) written_query: String,
    /// The HTTP headers sent with each request.
    pub(super) headers: Vec<(String, String)>,
    /// The layout of the projection's columns, which the directive keeps and the plan prunes.
    pub(super) layout: ColumnLayout,
    /// The largest number of rows of one atom that a request of a bound import sends.
    pub(super) page_size: usize,
    /// What happens when a request fails.
    pub(super) on_error: OnError,
}

/// What reading a SPARQL import that fetches before the load takes.
pub(crate) struct SparqlReading {
    /// The import's resolved options.
    spec: SparqlImportSpec,
    /// The selection of the solutions' columns and rows.
    selection: RowSelection,
}

impl SparqlReading {
    /// Returns the import's resolved options.
    pub(super) fn spec(&self) -> &SparqlImportSpec {
        &self.spec
    }
}

/// The largest number of rows of one atom that a request of a bound import sends,
/// unless the `page` option sets another number.
///
/// The number is assumed to stay within what common endpoints accept in one `VALUES` block.
const DEFAULT_PAGE_SIZE: usize = 10_000;

impl SparqlImportSpec {
    /// Returns the request that fetches this import's solutions.
    pub(super) fn request(&self) -> Request {
        let mut request = self.query.request(&self.endpoint);
        request.headers.extend(self.headers.iter().cloned());
        request
    }

    /// Returns the resource name under which this import's solutions are registered.
    ///
    /// It is the endpoint with the query, so that two queries to one endpoint get different
    /// names.
    pub(super) fn resource(&self) -> String {
        format!("{}?query={}", self.endpoint, self.written_query)
    }
}

/// Returns the endpoint that a SPARQL import's `options` give.
///
/// Fails for a missing endpoint, and for one that is not an HTTP URL.
fn sparql_endpoint(
    import: &PendingImport,
    options: &DirectiveOptions,
) -> Result<String, Diagnostic> {
    let Some(endpoint) = &options.endpoint else {
        return Err(TranslationError::OptionMissing {
            format: String::from("sparql"),
            option: String::from("endpoint"),
        }
        .at(import.span));
    };
    if !Request::is_remote(&endpoint.value) {
        return Err(TranslationError::EndpointNotHttp {
            endpoint: endpoint.value.clone(),
        }
        .at(endpoint.value_span.or(import.span)));
    }

    Ok(endpoint.value.clone())
}

impl Validator<'_> {
    /// Returns the validated query of a SPARQL import, written as `text` and read against
    /// `base`.
    ///
    /// Fails for a query that does not parse,
    /// and for a query without a projection, whose solutions have no columns to import.
    fn sparql_query(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
        text: &str,
        base: Option<&str>,
    ) -> Result<SparqlQuery, Diagnostic> {
        let query_span = value_span(&options.query).or(import.span);
        let query = SparqlQuery::parse(
            text,
            base,
            self.state
                .scope
                .prefixes()
                .iter()
                .map(|(name, iri)| (name.as_str(), iri.as_str())),
        )
        .map_err(|error| match error {
            // An error in a base that the directive gives is the fault of the `base` option.
            QueryError::Base { reason, .. } if options.base.is_some() => {
                TranslationError::option_type("base", "an absolute IRI")
                    .at(value_span(&options.base).or(import.span))
                    .with_note(reason)
            }
            error => TranslationError::NotASparqlQuery {
                reason: error.to_string(),
            }
            .at(query_span),
        })?;

        // This is checked before anything is fetched,
        // since the solutions of a query without a projection have no columns to import.
        if query.width() == 0 {
            return Err(TranslationError::SparqlNoProjection.at(query_span));
        }

        Ok(query)
    }

    /// Returns the warnings about the variables of a SPARQL import's query
    /// that no solution can bind.
    fn never_bound_warnings(
        &self,
        import: &PendingImport,
        query: &SparqlQuery,
        endpoint: &str,
    ) -> Vec<Diagnostic> {
        if query.keeps_names() {
            return Vec::new();
        }

        query
            .never_bound_variables()
            .into_iter()
            .map(|variable| {
                TranslationError::NeverBoundVariable {
                    variable: variable.to_owned(),
                }
                .at(import.span)
                .with_resource(endpoint.to_owned())
                .with_predicate(import.predicate.clone())
            })
            .collect()
    }

    /// Resolves one SPARQL import, whose directive gives `options`: its endpoint,
    /// its query with the import's condition, the selection of its solutions, and its table.
    ///
    /// A bound import is compiled into its fetch rule, and reads nothing when the program is
    /// loaded.
    pub(super) fn resolve_sparql(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let spec = self.sparql_import_spec(import, options)?;

        // Building the selection checks that the columns named after the predicate
        // match the query's projection, for a bound import too.
        let selection = self.import_selection(import, &spec.layout)?;
        let table =
            self.register_import(import, vec![Type::ANY; spec.layout.kept()], &spec.layout)?;

        // A bound import fetches during reasoning, like a rule.
        if !import.bindings.is_empty() {
            let (rule, names) = self.bound_sparql_import(import, &spec, table, selection)?;
            self.fetch_rules.push(FetchRule {
                index: import.rule_index,
                rule,
                names,
            });
            return Ok(ImportReading::Nothing);
        }

        Ok(ImportReading::Sparql(Box::new(SparqlReading {
            spec,
            selection,
        })))
    }

    /// Returns the resolved options of a SPARQL import from the `options` that its directive
    /// gives: its endpoint, its validated query with the import's condition,
    /// its column layout, and the options of its requests.
    ///
    /// The variables of the query that no solution can bind are reported as warnings.
    fn sparql_import_spec(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<SparqlImportSpec, Diagnostic> {
        let endpoint = sparql_endpoint(import, options)?;
        let text = given(&options.query).map_or(DEFAULT_QUERY, String::as_str);
        let base = given(&options.base)
            .map(String::as_str)
            .or(self.state.scope.base());
        let query = self.sparql_query(import, options, text, base)?;

        let kept = term_columns(
            import.format,
            given(&options.formats).map(Vec::as_slice),
            query.width(),
            value_span(&options.formats).or(import.span),
        )?;
        let written_query = match base {
            Some(base) => format!("BASE <{base}>\n{text}"),
            None => text.to_owned(),
        };
        for warning in self.never_bound_warnings(import, &query, &endpoint) {
            self.warn(warning);
        }

        let layout = self.state.plan.layout(&import.predicate, kept);
        let condition = self
            .import_condition(import, &layout)?
            .map(|(condition, _)| condition);
        let query = self.pushed_query(condition.as_ref(), query, &layout);

        Ok(SparqlImportSpec {
            endpoint,
            query,
            written_query,
            headers: options.headers().to_vec(),
            layout,
            page_size: given(&options.page).copied().unwrap_or(DEFAULT_PAGE_SIZE),
            on_error: options.on_error(),
        })
    }

    /// Returns the query with the parts of an import's condition that have a SPARQL form
    /// added.
    ///
    /// `condition` is the [import_condition](Self::import_condition), if there is one.
    /// A conjunct that requires a column to be identical to a constant is added as a `VALUES`
    /// block, and any other conjunct with a SPARQL form as a filter.
    /// The load still applies the whole condition to the rows it receives.
    /// The condition refers to delivered columns,
    /// which `layout` maps back to positions in the projection.
    /// An opaque query is returned unchanged.
    fn pushed_query(
        &self,
        condition: Option<&Operation>,
        query: SparqlQuery,
        layout: &ColumnLayout,
    ) -> SparqlQuery {
        let Some(condition) = condition else {
            return query;
        };
        if matches!(query.shape(), QueryShape::Opaque(_)) {
            return query;
        }

        let delivered = layout.delivered_columns();
        let mut conjuncts = Vec::new();
        condition.conjuncts(&mut conjuncts);
        let mut blocks = Vec::new();
        let mut expressions = Vec::new();
        for conjunct in conjuncts {
            if let Some(block) = self.sparql_values(conjunct, &delivered) {
                blocks.push(block);
            } else if let Some(expression) =
                self.sparql_condition(conjunct, query.variables(), &delivered)
            {
                expressions.push(expression);
            }
        }

        let query = if blocks.is_empty() {
            query
        } else {
            query.with_values(&blocks)
        };
        let expression = expressions
            .into_iter()
            .reduce(|left, right| Expression::And(Box::new(left), Box::new(right)));
        match expression {
            Some(expression) => query.with_filter(expression),
            None => query,
        }
    }
}

impl InputReader<'_> {
    /// Reads one resolved SPARQL import: the query's solutions, fetched before the load,
    /// become its predicate's rows.
    pub(super) fn read_sparql(
        &mut self,
        import: &PendingImport,
        reading: SparqlReading,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<(), Diagnostic> {
        let SparqlReading { spec, selection } = reading;

        // The solutions came from the fetch, or were registered under the
        // import's resource name. Otherwise the prefetch returned an error.
        let bytes = fetched
            .or_else(|| {
                self.validator
                    .setup
                    .resources
                    .get(&spec.resource())
                    .cloned()
            })
            .expect("the prefetch fetched or diagnosed every SPARQL import");
        let loaded = SparqlReader::new(spec.layout.source_width(), selection)
            .with_endpoint_blank_nodes()
            .read(
                &spec.endpoint,
                &bytes,
                self.validator.stores.dictionary,
                self.validator.setup.context,
            )?;
        self.absorb(
            self.validator.import_table(import),
            spec.layout.delivered(),
            loaded,
            &spec.endpoint,
            false,
        );
        Ok(())
    }
}
