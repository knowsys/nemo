//! The evaluation of the options of import and export directives:
//! the options that every format shares, the column formats, and the RDF variant.
//!
//! A directive's option list is parsed in one of two ways,
//! one for the DSV formats and one for the other formats.

use std::collections::{HashMap, HashSet};

use nemo_io::{
    compression::Compression,
    file_format::{AcceptedOptions, FileFormat, RdfVariant},
    remote,
    value_format::{ColumnFormat, ValueFormat},
};
use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, ValueRef},
};

use crate::{
    analysis::{StackProgramBuilder, VariableScope},
    diagnostics::TranslationError,
    engine::compile::translation::Validator,
    model::{Identifier, OnError, Span, Term, TermKind, option_key},
};

/// Returns the value of a `limit` option as a row count.
///
/// Fails for a value that is not a nonnegative integer.
fn row_limit(value: ValueRef<'_>, span: Option<Span>) -> Result<u64, Diagnostic> {
    match value {
        ValueRef::Number(count) if count.is_integral() && !count.is_negative() => Ok(count
            .to_i64()
            .and_then(|count| u64::try_from(count).ok())
            .unwrap_or(u64::MAX)),
        other => Err(TranslationError::LimitNotACount {
            value: other.to_string(),
        }
        .at(span)),
    }
}

/// Returns the format that a directive names, which must be a bare keyword.
///
/// `span` is the directive's position, for the error.
pub(super) fn named_format(
    format: &Identifier,
    span: Option<Span>,
) -> Result<FileFormat, Diagnostic> {
    // The format is a keyword, not a name, so the base does not apply.
    let Identifier::Bare(name) = format else {
        return Err(TranslationError::UnknownFormat {
            name: format.to_string(),
        }
        .at(span));
    };

    FileFormat::from_name(name)
        .ok_or_else(|| TranslationError::UnknownFormat { name: name.clone() }.at(span))
}

/// Returns the name of a directive's option, which must be a bare keyword.
///
/// `format` names the directive's format, for the error.
pub(super) fn option_name<'k>(key: &'k Term, format: &str) -> Result<&'k str, Diagnostic> {
    option_key(key).ok_or_else(|| {
        TranslationError::unknown_option(&key.to_string(), format)
            .at(key.span)
            .with_hint("write the option name bare, as `resource = …`")
    })
}

/// Fails for an option that a directive gives twice, at its second occurrence.
///
/// `format` names the directive's format, for an option name that is no bare keyword.
pub(super) fn distinct_options(options: &[(Term, Term)], format: &str) -> Result<(), Diagnostic> {
    let mut seen = HashSet::new();
    for (key, _) in options {
        let name = option_name(key, format)?;
        if !seen.insert(name) {
            return Err(TranslationError::DuplicateOption {
                option: name.to_owned(),
            }
            .at(key.span));
        }
    }

    Ok(())
}

/// Returns an IRI or string option value as text (for resources, bases, and endpoints),
/// or `None` for a value of another kind.
pub(super) fn iri_or_string(value: ValueRef<'_>) -> Option<String> {
    match value {
        ValueRef::Iri(iri) => Some(iri.to_string()),
        ValueRef::String(text) => Some(text.to_owned()),
        _ => None,
    }
}

/// Returns the value of an `on_error` option, which is a bare keyword, matched without
/// evaluation.
pub(super) fn on_error(value: &Term) -> Result<OnError, Diagnostic> {
    OnError::from_term(value).ok_or_else(|| {
        TranslationError::UnknownOptionValue {
            option: String::from("`on_error` value"),
            value: value.to_string(),
            accepted: OnError::NAMES.to_owned(),
        }
        .at(value.span)
    })
}

/// Returns whether a text is a valid HTTP header name,
/// which is a token of letters, digits and the symbols that HTTP allows in a token.
fn is_header_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

/// Returns whether a text is a header value that an HTTP request can send,
/// which consists of printable ASCII characters and tabs.
fn is_header_value(value: &str) -> bool {
    value
        .chars()
        .all(|character| character == '\t' || (' '..='~').contains(&character))
}

/// Returns one HTTP header, checked to be one that a request can send.
///
/// `name_span` and `value_span` are the positions of its name and its value, for the errors.
fn header(
    name: String,
    value: ValueRef<'_>,
    name_span: Option<Span>,
    value_span: Option<Span>,
) -> Result<(String, String), Diagnostic> {
    if !is_header_name(&name) {
        return Err(TranslationError::HeaderName { name }.at(name_span));
    }

    match value {
        ValueRef::String(text) if is_header_value(text) => Ok((name, text.to_owned())),
        _ => Err(TranslationError::HeaderValue { name }.at(value_span)),
    }
}

/// Returns the names of a `columns` option, which is a string or a tuple of strings,
/// or `None` for any other value and for a name that is given twice.
fn column_names(value: ValueRef<'_>) -> Option<Vec<String>> {
    let names: Vec<String> = match value {
        ValueRef::String(name) => vec![name.to_owned()],
        ValueRef::Tuple(tuple) if tuple.label().is_none() => tuple
            .elements()
            .map(|element| match element {
                ValueRef::String(name) => Some(name.to_owned()),
                _ => None,
            })
            .collect::<Option<_>>()?,
        _ => return None,
    };
    let distinct = names
        .iter()
        .enumerate()
        .all(|(index, name)| !names[..index].contains(name));

    distinct.then_some(names)
}

/// Checks the `columns` and `format` options of a directive against each other:
/// there is one name per format, and an import has no format that only writes.
fn check_columns(
    columns: Option<&[String]>,
    columns_span: Option<Span>,
    formats: Option<&[ColumnFormat]>,
    formats_span: Option<Span>,
    reading: bool,
) -> Result<(), Diagnostic> {
    if let (Some(names), Some(formats)) = (columns, formats)
        && names.len() != formats.len()
    {
        return Err(TranslationError::ColumnNameCount {
            names: names.len().into(),
            columns: formats.len().into(),
        }
        .at(columns_span));
    }

    // A format that only writes reads no cell of an import.
    if reading
        && let Some(written) = formats
            .into_iter()
            .flatten()
            .find(|column| column.value == ValueFormat::Text)
    {
        return Err(TranslationError::WriteOnlyFormat {
            format: written.to_string(),
        }
        .at(formats_span));
    }

    Ok(())
}

/// Returns, per column of a source of terms, such as RDF statements or SPARQL solutions,
/// whether a `format` option keeps it.
///
/// `term` keeps a column and `skip` drops it.
/// No other format applies, since the source writes the terms itself.
/// `columns` is the source's number of columns,
/// and `span` is the position of the `format` option's value.
pub(super) fn term_columns(
    format: FileFormat,
    formats: Option<&[ColumnFormat]>,
    columns: usize,
    span: Option<Span>,
) -> Result<Vec<bool>, Diagnostic> {
    let Some(formats) = formats else {
        return Ok(vec![true; columns]);
    };
    if formats.len() != columns {
        return Err(TranslationError::ColumnFormatCount {
            format: format.to_string(),
            columns: columns.into(),
            found: formats.len().into(),
        }
        .at(span));
    }

    formats
        .iter()
        .map(|column| match (column.value, column.optional) {
            (ValueFormat::Term, false) => Ok(true),
            (ValueFormat::Skip, _) => Ok(false),
            _ => Err(TranslationError::TermColumnFormat {
                format: column.to_string(),
            }
            .at(span)),
        })
        .collect()
}

/// The options that every format's directive may have, as far as the format accepts them.
///
/// These are the data's resource, the compression of the stream, the HTTP headers,
/// what a failed fetch does, and the row limit.
struct ResourceDirectiveOptions {
    /// The resource, if given.
    resource: Option<String>,
    /// The stream compression.
    compression: Compression,
    /// The HTTP headers for a remote resource.
    headers: Vec<(String, String)>,
    /// The position of the `http_headers` option, if given.
    headers_span: Option<Span>,
    /// What a failed fetch of a remote resource does, if given.
    on_error: Option<OnError>,
    /// The position of the `on_error` option, if given.
    on_error_span: Option<Span>,
    /// The largest number of rows, if given.
    limit: Option<u64>,
}

impl ResourceDirectiveOptions {
    /// Creates options with nothing given, which means automatic compression and every row.
    fn new() -> Self {
        Self {
            resource: None,
            compression: Compression::Auto,
            headers: Vec::new(),
            headers_span: None,
            on_error: None,
            on_error_span: None,
            limit: None,
        }
    }

    /// Records an option whose value is a keyword, matched without evaluation,
    /// if it is one of these options and the format accepts it.
    ///
    /// Returns `Ok(false)` for any other option.
    fn take_keyword(
        &mut self,
        key: &Term,
        name: &str,
        value: &Term,
        accepts: AcceptedOptions,
    ) -> Result<bool, Diagnostic> {
        if name != "on_error" || !accepts.http_headers {
            return Ok(false);
        }

        self.on_error = Some(on_error(value)?);
        self.on_error_span = key.span;
        Ok(true)
    }

    /// Records an evaluated option if it is one of these options and the format accepts it.
    ///
    /// Returns `Ok(false)` for any other option.
    fn take(
        &mut self,
        name: &str,
        value: ValueRef<'_>,
        span: Option<Span>,
        accepts: AcceptedOptions,
    ) -> Result<bool, Diagnostic> {
        match (name, value) {
            ("limit", value) if accepts.limit => self.limit = Some(row_limit(value, span)?),
            ("resource", value) => {
                self.resource = Some(iri_or_string(value).ok_or_else(|| {
                    TranslationError::option_type("resource", "a string or an IRI").at(span)
                })?);
            }
            ("compression", ValueRef::String(kind)) if accepts.compression => {
                self.compression = Compression::from_name(kind).ok_or_else(|| {
                    TranslationError::UnknownOptionValue {
                        option: String::from("`compression` value"),
                        value: kind.to_owned(),
                        accepted: String::from("gzip, none"),
                    }
                    .at(span)
                })?;
            }
            ("compression", _) if accepts.compression => {
                return Err(TranslationError::option_type("compression", "a string").at(span));
            }
            _ => return Ok(false),
        }

        Ok(true)
    }

    /// Checks that the HTTP headers and `on_error` are given only for a remote resource.
    fn check_remote(&self) -> Result<(), Diagnostic> {
        let remote = self
            .resource
            .as_deref()
            .is_some_and(remote::Request::is_remote);
        if !self.headers.is_empty() && !remote {
            return Err(TranslationError::HeadersNotRemote.at(self.headers_span));
        }
        if self.on_error.is_some() && !remote {
            return Err(TranslationError::OnErrorNotRemote.at(self.on_error_span));
        }

        Ok(())
    }
}

/// The evaluated options of a DSV directive, for imports and exports alike.
pub(crate) struct DsvDirectiveOptions {
    /// The column delimiter.
    pub(super) delimiter: u8,
    /// The format's name, which is also the default file extension.
    pub(super) extension: String,
    /// The resource, if given.
    pub(super) resource: Option<String>,
    /// The column formats of the `format` option, if given.
    pub(super) formats: Option<Vec<ColumnFormat>>,
    /// The column names of the `columns` option, if given.
    pub(super) columns: Option<Vec<String>>,
    /// Whether `"` quotes fields.
    pub(super) quoting: bool,
    /// Whether the first record is skipped.
    pub(super) ignore_headers: bool,
    /// The stream compression.
    pub(super) compression: Compression,
    /// The largest number of rows, if given.
    pub(super) limit: Option<u64>,
}

/// The evaluated options of a JSON, RDF, or Parquet directive.
pub(crate) struct PlainDirectiveOptions {
    /// The resource, if given.
    pub(super) resource: Option<String>,
    /// The base IRI, if given and the format accepts one.
    pub(super) base: Option<String>,
    /// The stream compression.
    pub(super) compression: Compression,
    /// The largest number of rows, if given and the format accepts a limit.
    pub(super) limit: Option<u64>,
    /// The column formats of the `format` option, if given and the format accepts them.
    pub(super) formats: Option<Vec<ColumnFormat>>,
    /// The position of the `format` option's value, if given.
    pub(super) formats_span: Option<Span>,
    /// The column names of the `columns` option, if given and the format accepts them.
    pub(super) columns: Option<Vec<String>>,
    /// The place of the records inside a document, if given and the format accepts it.
    pub(super) path: Option<String>,
}

impl Validator<'_> {
    /// Evaluates the guard bindings of a directive.
    ///
    /// Fails for a variable bound twice.
    pub(super) fn guard_bindings(
        &self,
        guards: &[(String, Term)],
    ) -> Result<HashMap<String, DataValue>, Diagnostic> {
        let mut bindings = HashMap::new();
        for (name, term) in guards {
            if bindings.contains_key(name) {
                return Err(TranslationError::GuardBoundTwice { name: name.clone() }.at(term.span));
            }

            bindings.insert(name.clone(), self.evaluate(term)?);
        }

        Ok(bindings)
    }

    /// Evaluates the value of a directive's option to one ground value,
    /// with the guard bindings in scope.
    pub(super) fn option_value(
        &self,
        term: &Term,
        bindings: &HashMap<String, DataValue>,
    ) -> Result<DataValue, Diagnostic> {
        let mut builder = StackProgramBuilder::default();
        builder.term(self, VariableScope::Bindings(bindings), term)?;
        let program = builder.finish(term.span)?;
        let mut stack = Vec::with_capacity(program.stack_bound());

        program
            .evaluate(self.setup.context, &mut stack, &[])
            .as_result()
            .map(|value| value.to_owned())
            .map_err(|_| TranslationError::OptionUnevaluable.at(term.span))
    }

    /// Parses the format name and options of a DSV directive,
    /// of an import if `reading` is set and of an export otherwise.
    ///
    /// The option values are evaluated with the guard `bindings` in scope.
    /// `span` is the directive's position, for a missing delimiter.
    pub(super) fn dsv_directive(
        &self,
        format: FileFormat,
        options: &[(Term, Term)],
        bindings: &HashMap<String, DataValue>,
        span: Option<Span>,
        reading: bool,
    ) -> Result<DsvDirectiveOptions, Diagnostic> {
        assert!(
            format.is_dsv(),
            "`{format}` is not a delimiter-separated format"
        );
        let accepts = format.options(reading);
        let mut common = ResourceDirectiveOptions::new();
        let mut delimiter_option = None;
        let mut formats = None;
        let mut formats_span = None;
        let mut columns = None;
        let mut columns_span = None;
        let mut quoting = true;
        let mut ignore_headers = None;
        for (key, value) in options {
            let name = option_name(key, format.name())?;
            if !reading
                && matches!(
                    name,
                    "ignore_headers" | "quoting" | "http_headers" | "on_error"
                )
            {
                return Err(TranslationError::ReadOptionOnExport {
                    option: name.to_owned(),
                }
                .at(key.span));
            }

            // The column formats are keywords, matched without evaluation.
            if name == "format" {
                formats = Some(self.column_formats(value)?);
                formats_span = value.span;
                continue;
            }
            if name == "http_headers" && accepts.http_headers {
                common.headers = self.header_option(value, bindings)?;
                common.headers_span = key.span;
                continue;
            }
            if common.take_keyword(key, name, value, accepts)? {
                continue;
            }

            let evaluated = self.option_value(value, bindings)?;
            if common.take(name, evaluated.as_ref(), value.span, accepts)? {
                continue;
            }

            match (name, evaluated.as_ref()) {
                ("columns", names) => {
                    columns = Some(column_names(names).ok_or_else(|| {
                        TranslationError::option_type(
                            "columns",
                            "a string or a tuple of strings, each of them once",
                        )
                        .at(value.span)
                    })?);
                    columns_span = value.span;
                }

                // The format names `csv` and `tsv` fix their delimiters.
                ("delimiter", _) if format != FileFormat::Dsv => {
                    return Err(TranslationError::unknown_option(name, format.name())
                        .at(key.span)
                        .with_hint("read or write another delimiter with `dsv`"));
                }
                ("delimiter", ValueRef::String(text)) if text.len() == 1 => {
                    delimiter_option = Some(text.as_bytes()[0]);
                }
                ("delimiter", _) => {
                    return Err(TranslationError::option_type(
                        "delimiter",
                        "a string of one ASCII character",
                    )
                    .at(value.span));
                }
                ("ignore_headers", ValueRef::Boolean(flag)) => {
                    ignore_headers = Some((flag, key.span))
                }
                ("quoting", ValueRef::Boolean(flag)) => quoting = flag,
                ("ignore_headers" | "quoting", _) => {
                    return Err(TranslationError::option_type(name, "a boolean").at(value.span));
                }
                _ => {
                    return Err(TranslationError::unknown_option(name, format.name()).at(key.span));
                }
            }
        }

        common.check_remote()?;

        // The header that names the columns is read, so it is not skipped as well.
        if let (Some(_), Some((_, span))) = (&columns, ignore_headers) {
            return Err(TranslationError::HeaderOptions.at(span));
        }

        check_columns(
            columns.as_deref(),
            columns_span,
            formats.as_deref(),
            formats_span,
            reading,
        )?;

        let delimiter = match format {
            FileFormat::Csv => b',',
            FileFormat::Tsv => b'\t',
            _ => delimiter_option.ok_or_else(|| {
                TranslationError::OptionMissing {
                    format: String::from("dsv"),
                    option: String::from("delimiter"),
                }
                .at(span)
            })?,
        };

        Ok(DsvDirectiveOptions {
            delimiter,
            extension: format.name().to_owned(),
            resource: common.resource,
            formats,
            columns,
            quoting,
            ignore_headers: ignore_headers.is_some_and(|(flag, _)| flag),
            compression: common.compression,
            limit: common.limit,
        })
    }

    /// Parses the options of a JSON, RDF, or Parquet directive, of an import if `reading` is
    /// set and of an export otherwise.
    ///
    /// The option values are evaluated with the guard `bindings` in scope,
    /// and an option that the format does not accept is an error.
    pub(super) fn plain_directive(
        &self,
        format: FileFormat,
        options: &[(Term, Term)],
        bindings: &HashMap<String, DataValue>,
        reading: bool,
    ) -> Result<PlainDirectiveOptions, Diagnostic> {
        let accepts = format.options(reading);
        let mut common = ResourceDirectiveOptions::new();
        let mut base = None;
        let mut formats = None;
        let mut formats_span = None;
        let mut columns = None;
        let mut columns_span = None;
        let mut path = None;
        for (key, value) in options {
            let name = option_name(key, format.name())?;

            // An option about fetching, which this format's imports accept,
            // is an error in an export.
            if !reading
                && format.options(true).http_headers
                && matches!(name, "http_headers" | "on_error")
            {
                return Err(TranslationError::ReadOptionOnExport {
                    option: name.to_owned(),
                }
                .at(key.span));
            }

            // The column formats are keywords, matched without evaluation.
            if name == "format" && accepts.format {
                formats = Some(self.column_formats(value)?);
                formats_span = value.span;
                continue;
            }
            if name == "http_headers" && accepts.http_headers {
                common.headers = self.header_option(value, bindings)?;
                common.headers_span = key.span;
                continue;
            }
            if common.take_keyword(key, name, value, accepts)? {
                continue;
            }

            let evaluated = self.option_value(value, bindings)?;
            if common.take(name, evaluated.as_ref(), value.span, accepts)? {
                continue;
            }

            match (name, evaluated.as_ref()) {
                ("base", ValueRef::Iri(_) | ValueRef::String(_)) if accepts.base => {
                    base = iri_or_string(evaluated.as_ref());
                }
                ("base", _) if accepts.base => {
                    return Err(
                        TranslationError::option_type("base", "an IRI or a string").at(value.span)
                    );
                }
                ("columns", names) if accepts.columns => {
                    columns = Some(column_names(names).ok_or_else(|| {
                        TranslationError::option_type(
                            "columns",
                            "a string or a tuple of strings, each of them once",
                        )
                        .at(value.span)
                    })?);
                    columns_span = value.span;
                }
                ("path", ValueRef::String(pointer)) if accepts.path => {
                    path = Some(pointer.to_owned());
                }
                ("path", _) if accepts.path => {
                    return Err(TranslationError::option_type(
                        "path",
                        "a string that holds a JSON Pointer, such as \"/message/items\"",
                    )
                    .at(value.span));
                }
                _ => {
                    return Err(TranslationError::unknown_option(name, format.name()).at(key.span));
                }
            }
        }

        common.check_remote()?;
        check_columns(
            columns.as_deref(),
            columns_span,
            formats.as_deref(),
            formats_span,
            reading,
        )?;

        Ok(PlainDirectiveOptions {
            resource: common.resource,
            base,
            compression: common.compression,
            limit: common.limit,
            formats,
            formats_span,
            columns,
            path,
        })
    }

    /// Returns the name–value pairs of an `http_headers` option.
    ///
    /// A key written as a bare name is the header name as written,
    /// since the program's base and prefixes apply to the names of values, not to headers.
    /// A value given in another way, such as a parameter whose value is a map,
    /// is evaluated first.
    pub(super) fn header_option(
        &self,
        value: &Term,
        bindings: &HashMap<String, DataValue>,
    ) -> Result<Vec<(String, String)>, Diagnostic> {
        if let TermKind::Map { label: None, pairs } = &value.kind {
            return pairs
                .iter()
                .map(|(key, entry)| {
                    let name = match &key.kind {
                        TermKind::Constant(Identifier::Bare(name)) => name.clone(),
                        TermKind::String(text) => text.clone(),
                        _ => {
                            let evaluated = self.option_value(key, bindings)?;
                            match evaluated.as_ref() {
                                ValueRef::String(text) => text.to_owned(),
                                _ => {
                                    return Err(TranslationError::HeaderName {
                                        name: key.to_string(),
                                    }
                                    .at(key.span.or(value.span)));
                                }
                            }
                        }
                    };
                    let evaluated = self.option_value(entry, bindings)?;
                    header(
                        name,
                        evaluated.as_ref(),
                        key.span.or(value.span),
                        entry.span.or(value.span),
                    )
                })
                .collect();
        }

        let evaluated = self.option_value(value, bindings)?;
        let ValueRef::Map(map) = evaluated.as_ref() else {
            return Err(
                TranslationError::option_type("http_headers", "a map of names to strings")
                    .at(value.span),
            );
        };

        map.pairs()
            .map(|(name, entry)| {
                let Some(name) = iri_or_string(name) else {
                    return Err(TranslationError::HeaderName {
                        name: name.to_string(),
                    }
                    .at(value.span));
                };

                header(name, entry, value.span, value.span)
            })
            .collect()
    }

    /// Returns the variant of an RDF format,
    /// and resolves the generic `rdf` format by the resource's extension.
    ///
    /// Fails if the generic format has no resource to resolve by,
    /// or if the extension names no variant.
    pub(super) fn rdf_variant(
        &self,
        format: FileFormat,
        resource: Option<&str>,
        span: Option<Span>,
    ) -> Result<RdfVariant, Diagnostic> {
        if resource.is_none() && format == FileFormat::Rdf(None) {
            return Err(TranslationError::OptionMissing {
                format: format.name().to_owned(),
                option: String::from("resource"),
            }
            .at(span));
        }

        format
            .rdf_variant(resource)
            .ok_or_else(|| TranslationError::RdfExtensionUnknown.at(span))
    }

    /// Parses the value of a `format` option, which is a column format name or a tuple of
    /// them.
    ///
    /// A name with the marker `?`, as in `int?`, is the format of a column that admits a
    /// missing value.
    pub(super) fn column_formats(&self, value: &Term) -> Result<Vec<ColumnFormat>, Diagnostic> {
        let single = |term: &Term| -> Result<ColumnFormat, Diagnostic> {
            let TermKind::Constant(Identifier::Bare(name)) = &term.kind else {
                return Err(TranslationError::ColumnFormatNotName.at(term.span));
            };
            ColumnFormat::from_name(name).ok_or_else(|| {
                TranslationError::UnknownOptionValue {
                    option: String::from("column format"),
                    value: name.clone(),
                    accepted: ValueFormat::NAMES.to_owned(),
                }
                .at(term.span)
            })
        };
        match &value.kind {
            TermKind::Tuple(terms) => terms.iter().map(single).collect(),
            _ => Ok(vec![single(value)?]),
        }
    }
}
