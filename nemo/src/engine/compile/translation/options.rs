//! The options of import and export directives.
//!
//! [directive_options](Validator::directive_options) reads the options of a directive in any
//! format: it checks that the format accepts each option, and reads each value on its own.
//! [dsv_directive] and [plain_directive] then check the options of their formats against
//! each other, and fill in the defaults.
//! [DirectiveOptions] has the defaults of the options for remote resources,
//! `http_headers` and `on_error`.

use std::collections::{HashMap, HashSet};

use nemo_io::{
    compression::Compression,
    file_format::{FileFormat, RdfVariant},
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
    model::{DirectiveOption, Identifier, OnError, OptionValue, Span, Term, TermKind},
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

/// Returns the value of a `page` option as a number of rows.
///
/// Fails for a value that is not a positive integer.
fn page_size(value: ValueRef<'_>, span: Option<Span>) -> Result<usize, Diagnostic> {
    match value {
        ValueRef::Number(count)
            if count.is_integral() && !count.is_negative() && !count.is_zero() =>
        {
            Ok(count
                .to_i64()
                .and_then(|count| usize::try_from(count).ok())
                .unwrap_or(usize::MAX))
        }
        other => Err(TranslationError::PageNotACount {
            value: other.to_string(),
        }
        .at(span)),
    }
}

/// Returns the value of a `compression` option, which names a compression.
fn compression(value: ValueRef<'_>, span: Option<Span>) -> Result<Compression, Diagnostic> {
    let ValueRef::String(kind) = value else {
        return Err(TranslationError::option_type("compression", "a string").at(span));
    };

    Compression::from_name(kind).ok_or_else(|| {
        TranslationError::UnknownOptionValue {
            option: String::from("`compression` value"),
            value: kind.to_owned(),
            accepted: String::from("gzip, none"),
        }
        .at(span)
    })
}

/// Returns the value of a `delimiter` option, which is one ASCII character.
fn delimiter(value: ValueRef<'_>, span: Option<Span>) -> Result<u8, Diagnostic> {
    match value {
        ValueRef::String(text) if text.len() == 1 => Ok(text.as_bytes()[0]),
        _ => Err(
            TranslationError::option_type("delimiter", "a string of one ASCII character").at(span),
        ),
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

/// Fails for an option that a directive gives twice, at its second occurrence.
pub(super) fn distinct_options(options: &[DirectiveOption]) -> Result<(), Diagnostic> {
    let mut seen = HashSet::new();
    for option in options {
        if !seen.insert(option.name.as_str()) {
            return Err(TranslationError::DuplicateOption {
                option: option.name.clone(),
            }
            .at(option.span));
        }
    }

    Ok(())
}

/// Returns whether a directive in `format` accepts the option `name`,
/// a directive that imports if `reading` is set and one that exports otherwise.
fn accepts(format: FileFormat, name: &str, reading: bool) -> bool {
    let shared = format.options(reading);
    match name {
        "resource" => format != FileFormat::Sparql,
        "base" => shared.base,
        "compression" => shared.compression,
        "http_headers" | "on_error" => shared.http_headers,
        "limit" => shared.limit,
        "format" => shared.format,
        "columns" => shared.columns,
        "path" => shared.path,
        "delimiter" => format == FileFormat::Dsv,
        "quoting" | "ignore_headers" => format.is_dsv() && reading,
        "endpoint" | "query" | "page" => format == FileFormat::Sparql,
        _ => false,
    }
}

/// Fails for an option that a directive in `format` does not accept,
/// a directive that imports if `reading` is set and one that exports otherwise.
fn check_accepted(
    format: FileFormat,
    option: &DirectiveOption,
    reading: bool,
) -> Result<(), Diagnostic> {
    let name = option.name.as_str();
    if accepts(format, name, reading) {
        return Ok(());
    }

    // An option about reading, which the format's imports accept, has an error of its own in
    // an export.
    if !reading
        && matches!(
            name,
            "http_headers" | "on_error" | "ignore_headers" | "quoting"
        )
        && accepts(format, name, true)
    {
        return Err(TranslationError::ReadOptionOnExport {
            option: name.to_owned(),
        }
        .at(option.span));
    }

    let unknown = TranslationError::unknown_option(name, format.name()).at(option.span);

    // The format names `csv` and `tsv` fix their delimiters.
    if name == "delimiter" && format.is_dsv() {
        return Err(unknown.with_hint("read or write another delimiter with `dsv`"));
    }

    Err(unknown)
}

/// Returns an IRI or string option value as text (for resources, bases, and endpoints),
/// or `None` for a value of another kind.
fn iri_or_string(value: ValueRef<'_>) -> Option<String> {
    match value {
        ValueRef::Iri(iri) => Some(iri.to_string()),
        ValueRef::String(text) => Some(text.to_owned()),
        _ => None,
    }
}

/// Returns the value of an `on_error` option, which is one of its keywords.
fn on_error(value: &OptionValue) -> Result<OnError, Diagnostic> {
    OnError::from_value(value).ok_or_else(|| {
        TranslationError::UnknownOptionValue {
            option: String::from("`on_error` value"),
            value: value.to_string(),
            accepted: OnError::NAMES.to_owned(),
        }
        .at(value.span())
    })
}

/// Returns the column formats of a `format` option,
/// whose value is the keyword of a column format or a tuple of such keywords.
///
/// A keyword with the marker `?`, as in `int?`,
/// is the format of a column that admits a missing value.
fn column_formats(value: &OptionValue) -> Result<Vec<ColumnFormat>, Diagnostic> {
    let Some(keywords) = value.keywords() else {
        return Err(TranslationError::ColumnFormatNotName.at(value.span()));
    };

    keywords
        .iter()
        .map(|keyword| {
            ColumnFormat::from_name(&keyword.to_string()).ok_or_else(|| {
                let problem = TranslationError::UnknownOptionValue {
                    option: String::from("column format"),
                    value: keyword.to_string(),
                    accepted: ValueFormat::NAMES.to_owned(),
                }
                .at(keyword.span);

                // A program that names `term` means the format that reads any value.
                match keyword.name.as_str() {
                    "term" => {
                        let marker = if keyword.marked { "?" } else { "" };
                        problem.with_hint(format!("write `any{marker}`, which reads any value"))
                    }
                    _ => problem,
                }
            })
        })
        .collect()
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

/// Checks the `columns` and `format` options of a directive in `format` against each other:
/// there is one name per column format, an import has no column format that only writes,
/// and JSON has no column format that reads or writes text.
fn check_columns(
    format: FileFormat,
    options: &DirectiveOptions,
    reading: bool,
) -> Result<(), Diagnostic> {
    if let (Some(names), Some(formats)) = (&options.columns, &options.formats)
        && names.value.len() != formats.value.len()
    {
        return Err(TranslationError::ColumnNameCount {
            names: names.value.len().into(),
            columns: formats.value.len().into(),
        }
        .at(names.value_span));
    }

    // A format that only writes reads no cell of an import.
    if reading
        && let Some(formats) = &options.formats
        && let Some(written) = formats
            .value
            .iter()
            .find(|column| column.value == ValueFormat::Text)
    {
        return Err(TranslationError::WriteOnlyFormat {
            format: written.to_string(),
        }
        .at(formats.value_span));
    }

    if matches!(format, FileFormat::Json | FileFormat::Jsonl)
        && let Some(formats) = &options.formats
        && let Some(text) = formats
            .value
            .iter()
            .find(|column| column.value == ValueFormat::Nemo)
    {
        return Err(TranslationError::JsonTextFormat {
            format: text.to_string(),
        }
        .at(formats.value_span));
    }

    Ok(())
}

/// Returns, per column of a source of terms, such as RDF statements or SPARQL solutions,
/// whether a `format` option keeps it.
///
/// `any` keeps a column and `skip` drops it.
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
            (ValueFormat::Any, false) => Ok(true),
            (ValueFormat::Skip, _) => Ok(false),
            _ => Err(TranslationError::TermColumnFormat {
                format: column.to_string(),
            }
            .at(span)),
        })
        .collect()
}

/// An option that a directive gives, with its value read and checked on its own.
#[derive(Clone)]
pub(crate) struct GivenOption<T> {
    /// The value.
    pub(super) value: T,
    /// The position of the option's name.
    pub(super) name_span: Option<Span>,
    /// The position of the option's value.
    pub(super) value_span: Option<Span>,
}

impl<T> GivenOption<T> {
    /// Returns the value read from `option`, with the option's positions.
    fn new(option: &DirectiveOption, value: T) -> Self {
        Self {
            value,
            name_span: option.span,
            value_span: option.value.span(),
        }
    }
}

/// Returns the value of an option, if the directive gives it.
pub(super) fn given<T>(option: &Option<GivenOption<T>>) -> Option<&T> {
    option.as_ref().map(|given| &given.value)
}

/// Returns the position of an option's value, if the directive gives the option.
pub(super) fn value_span<T>(option: &Option<GivenOption<T>>) -> Option<Span> {
    option.as_ref().and_then(|given| given.value_span)
}

/// The options that an import or export directive gives, each one read and checked on its own.
///
/// A field is `None` if the directive does not give the option.
#[derive(Default, Clone)]
pub(crate) struct DirectiveOptions {
    /// `resource`: the file or URL of the data.
    pub(super) resource: Option<GivenOption<String>>,
    /// `compression`: the compression of the stream.
    pub(super) compression: Option<GivenOption<Compression>>,
    /// `http_headers`: the headers of a request for a remote resource.
    pub(super) headers: Option<GivenOption<Vec<(String, String)>>>,
    /// `on_error`: what a failed fetch of a remote resource does.
    pub(super) on_error: Option<GivenOption<OnError>>,
    /// `limit`: the largest number of rows.
    pub(super) limit: Option<GivenOption<u64>>,
    /// `base`: the IRI that relative IRIs are resolved against.
    pub(super) base: Option<GivenOption<String>>,
    /// `format`: the format of each column.
    pub(super) formats: Option<GivenOption<Vec<ColumnFormat>>>,
    /// `columns`: the names of the columns in the resource.
    pub(super) columns: Option<GivenOption<Vec<String>>>,
    /// `path`: the place of the records inside a JSON document.
    pub(super) path: Option<GivenOption<String>>,
    /// `delimiter`: the column delimiter of a DSV resource.
    pub(super) delimiter: Option<GivenOption<u8>>,
    /// `quoting`: whether `"` quotes the fields of a DSV resource.
    pub(super) quoting: Option<GivenOption<bool>>,
    /// `ignore_headers`: whether the first record of a DSV resource is skipped.
    pub(super) ignore_headers: Option<GivenOption<bool>>,
    /// `endpoint`: the URL of a SPARQL endpoint.
    pub(super) endpoint: Option<GivenOption<String>>,
    /// `query`: the text of a SPARQL query.
    pub(super) query: Option<GivenOption<String>>,
    /// `page`: the largest number of rows of one atom that a request of a bound SPARQL import
    /// sends.
    pub(super) page: Option<GivenOption<usize>>,
}

impl DirectiveOptions {
    /// Returns the resource, if the directive gives one.
    pub(super) fn resource(&self) -> Option<&str> {
        given(&self.resource).map(String::as_str)
    }

    /// Returns the HTTP headers of a request for the resource, which are none by default.
    pub(super) fn headers(&self) -> &[(String, String)] {
        given(&self.headers).map_or(&[], Vec::as_slice)
    }

    /// Returns what a failed fetch of the resource does, which is [OnError::Fail] by default.
    pub(super) fn on_error(&self) -> OnError {
        given(&self.on_error).copied().unwrap_or_default()
    }

    /// Checks that the HTTP headers and `on_error` are given only for a remote resource.
    fn check_remote(&self) -> Result<(), Diagnostic> {
        let remote = self.resource().is_some_and(remote::Request::is_remote);
        if let Some(headers) = &self.headers
            && !headers.value.is_empty()
            && !remote
        {
            return Err(TranslationError::HeadersNotRemote.at(headers.name_span));
        }
        if let Some(on_error) = &self.on_error
            && !remote
        {
            return Err(TranslationError::OnErrorNotRemote.at(on_error.name_span));
        }

        Ok(())
    }
}

/// The options of a DSV directive, for imports and exports alike.
#[derive(Clone)]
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

/// Returns the options of a DSV directive in `format` from the options that it gives,
/// of an import if `reading` is set and of an export otherwise.
///
/// The options are checked against each other.
/// `span` is the directive's position, for a missing delimiter.
pub(super) fn dsv_directive(
    format: FileFormat,
    options: &DirectiveOptions,
    span: Option<Span>,
    reading: bool,
) -> Result<DsvDirectiveOptions, Diagnostic> {
    assert!(
        format.is_dsv(),
        "`{format}` is not a delimiter-separated format"
    );
    options.check_remote()?;

    // The header that names the columns is read, so it is not skipped as well.
    if options.columns.is_some()
        && let Some(ignore_headers) = &options.ignore_headers
    {
        return Err(TranslationError::HeaderOptions.at(ignore_headers.name_span));
    }

    check_columns(format, options, reading)?;

    let delimiter = match format {
        FileFormat::Csv => b',',
        FileFormat::Tsv => b'\t',
        _ => given(&options.delimiter).copied().ok_or_else(|| {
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
        resource: options.resource().map(str::to_owned),
        formats: given(&options.formats).cloned(),
        columns: given(&options.columns).cloned(),
        quoting: given(&options.quoting).copied().unwrap_or(true),
        ignore_headers: given(&options.ignore_headers).copied().unwrap_or(false),
        compression: given(&options.compression).copied().unwrap_or_default(),
        limit: given(&options.limit).copied(),
    })
}

/// The options of a JSON, RDF, or Parquet directive.
#[derive(Clone)]
pub(crate) struct PlainDirectiveOptions {
    /// The resource, if given.
    pub(super) resource: Option<String>,
    /// The base IRI, if given.
    pub(super) base: Option<String>,
    /// The stream compression.
    pub(super) compression: Compression,
    /// The largest number of rows, if given.
    pub(super) limit: Option<u64>,
    /// The column formats of the `format` option, if given.
    pub(super) formats: Option<Vec<ColumnFormat>>,
    /// The position of the `format` option's value, if given.
    pub(super) formats_span: Option<Span>,
    /// The column names of the `columns` option, if given.
    pub(super) columns: Option<Vec<String>>,
    /// The place of the records inside a document, if given.
    pub(super) path: Option<String>,
}

/// Returns the options of a JSON, RDF, or Parquet directive in `format` from the options that
/// it gives, of an import if `reading` is set and of an export otherwise.
///
/// The options are checked against each other.
pub(super) fn plain_directive(
    format: FileFormat,
    options: &DirectiveOptions,
    reading: bool,
) -> Result<PlainDirectiveOptions, Diagnostic> {
    options.check_remote()?;
    check_columns(format, options, reading)?;

    Ok(PlainDirectiveOptions {
        resource: options.resource().map(str::to_owned),
        base: given(&options.base).cloned(),
        compression: given(&options.compression).copied().unwrap_or_default(),
        limit: given(&options.limit).copied(),
        formats: given(&options.formats).cloned(),
        formats_span: value_span(&options.formats),
        columns: given(&options.columns).cloned(),
        path: given(&options.path).cloned(),
    })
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

    /// Reads the options that a directive in `format` gives,
    /// of an import if `reading` is set and of an export otherwise.
    ///
    /// The options are taken in the order that the directive gives them.
    /// Each one is checked to be one that the format accepts,
    /// and its value is read and checked on its own,
    /// with the guard `bindings` in scope.
    pub(super) fn directive_options(
        &self,
        format: FileFormat,
        options: &[DirectiveOption],
        bindings: &HashMap<String, DataValue>,
        reading: bool,
    ) -> Result<DirectiveOptions, Diagnostic> {
        let mut read = DirectiveOptions::default();
        for option in options {
            check_accepted(format, option, reading)?;
            self.read_option(option, bindings, &mut read)?;
        }

        Ok(read)
    }

    /// Reads the value of one option, which the directive's format accepts, into `read`.
    ///
    /// The value of a term is evaluated with the guard `bindings` in scope.
    fn read_option(
        &self,
        option: &DirectiveOption,
        bindings: &HashMap<String, DataValue>,
        read: &mut DirectiveOptions,
    ) -> Result<(), Diagnostic> {
        let name = option.name.as_str();
        match name {
            "format" => {
                read.formats = Some(GivenOption::new(option, column_formats(&option.value)?));
                return Ok(());
            }
            "on_error" => {
                read.on_error = Some(GivenOption::new(option, on_error(&option.value)?));
                return Ok(());
            }
            _ => {}
        }

        // Only `format` and `on_error` take keywords.
        let Some(term) = option.value.term() else {
            return Err(TranslationError::option_type(name, "a term").at(option.value.span()));
        };
        if name == "http_headers" {
            read.headers = Some(GivenOption::new(
                option,
                self.header_option(term, bindings)?,
            ));
            return Ok(());
        }

        let evaluated = self.option_value(term, bindings)?;
        let value = evaluated.as_ref();
        let span = term.span;
        let wrong_type = |expected: &str| TranslationError::option_type(name, expected).at(span);
        let string_or_iri =
            |expected: &str| iri_or_string(value).ok_or_else(|| wrong_type(expected));
        let string = |expected: &str| match value {
            ValueRef::String(text) => Ok(text.to_owned()),
            _ => Err(wrong_type(expected)),
        };
        let boolean = || match value {
            ValueRef::Boolean(flag) => Ok(flag),
            _ => Err(wrong_type("a boolean")),
        };

        match name {
            "resource" => {
                read.resource = Some(GivenOption::new(
                    option,
                    string_or_iri("a string or an IRI")?,
                ));
            }
            "endpoint" => {
                read.endpoint = Some(GivenOption::new(
                    option,
                    string_or_iri("a string or an IRI")?,
                ));
            }
            "base" => {
                read.base = Some(GivenOption::new(
                    option,
                    string_or_iri("an IRI or a string")?,
                ))
            }
            "query" => read.query = Some(GivenOption::new(option, string("a string")?)),
            "path" => {
                let pointer =
                    string("a string that holds a JSON Pointer, such as \"/message/items\"")?;
                read.path = Some(GivenOption::new(option, pointer));
            }
            "columns" => {
                let names = column_names(value).ok_or_else(|| {
                    wrong_type("a string or a tuple of strings, each of them once")
                })?;
                read.columns = Some(GivenOption::new(option, names));
            }
            "quoting" => read.quoting = Some(GivenOption::new(option, boolean()?)),
            "ignore_headers" => read.ignore_headers = Some(GivenOption::new(option, boolean()?)),
            "delimiter" => read.delimiter = Some(GivenOption::new(option, delimiter(value, span)?)),
            "compression" => {
                read.compression = Some(GivenOption::new(option, compression(value, span)?));
            }
            "limit" => read.limit = Some(GivenOption::new(option, row_limit(value, span)?)),
            "page" => read.page = Some(GivenOption::new(option, page_size(value, span)?)),
            _ => unreachable!("`{name}` is checked to be an option that the format accepts"),
        }

        Ok(())
    }

    /// Evaluates the value of a directive's option to one ground value,
    /// with the guard bindings in scope.
    fn option_value(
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

    /// Returns the name–value pairs of an `http_headers` option,
    /// whose value is a map of header names to strings.
    ///
    /// A header name is a string or an IRI.
    /// A map written in the option is evaluated pair by pair,
    /// so that a problem points at its pair.
    fn header_option(
        &self,
        value: &Term,
        bindings: &HashMap<String, DataValue>,
    ) -> Result<Vec<(String, String)>, Diagnostic> {
        if let TermKind::Map { label: None, pairs } = &value.kind {
            return pairs
                .iter()
                .map(|(key, entry)| {
                    let Some(name) = iri_or_string(self.option_value(key, bindings)?.as_ref())
                    else {
                        return Err(TranslationError::HeaderName {
                            name: key.to_string(),
                        }
                        .at(key.span.or(value.span)));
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
}
