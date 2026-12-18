//! The kinds of problems that imports and exports report,
//! and the resource a diagnostic is about.

use std::{fmt::Display, path::Path};

use nemo_physical::{diagnostic_kinds, diagnostics::Diagnostic};

/// The name of the diagnostic field that names the resource a problem is about.
const RESOURCE: &str = "resource";

/// Diagnostics that name the resource they are about, such as a file path, an IRI or an endpoint.
///
/// The resource is the diagnostic's field `resource`.
/// Either the diagnostic's kind declares that field,
/// or [with_resource](Self::with_resource) adds it to a diagnostic whose kind does not declare it.
pub trait AboutResource: Sized {
    /// Names the resource the problem is about.
    fn with_resource(self, resource: impl Into<String>) -> Self;

    /// Returns the resource the problem is about, or `None` if none is named.
    fn resource(&self) -> Option<&str>;
}

impl AboutResource for Diagnostic {
    fn with_resource(self, resource: impl Into<String>) -> Self {
        self.with_field(RESOURCE, resource)
    }

    fn resource(&self) -> Option<&str> {
        self.field(RESOURCE)
    }
}

diagnostic_kinds! {
    /// A problem reading or writing a resource.
    ///
    /// Either the resource's bytes could not be reached,
    /// or they were not what the format expects.
    pub enum IoError {
        HeaderLacksColumn { name: String }
            => HEADER_LACKS_COLUMN = 5107, error, "the resource has no column `{name}`",
               explain "An import that names its columns finds each column of the resource \
                        by its name. Delimiter-separated values have the names in their \
                        first row, the header, and a Parquet file names its own columns. One \
                        of the names is not among them.";
        HeaderRepeatsColumn { name: String }
            => HEADER_REPEATS_COLUMN = 5108, error,
               "the resource has more than one column `{name}`",
               explain "An import that names its columns finds each column of the resource \
                        by its name. Delimiter-separated values have the names in their \
                        first row, the header, and a Parquet file names its own columns. The \
                        resource has one of the names more than once, so the name does not \
                        say which column is meant.";
        SparqlResponseUnreadable { reason: String }
            => SPARQL_RESPONSE_UNREADABLE = 5305, error,
               "could not read the SPARQL response: {reason}",
               explain "The response of a SPARQL endpoint could not be read to its end, for \
                        example because it is not valid UTF-8.";
        SparqlResponseCut { endpoint: String, reason: String }
            => SPARQL_RESPONSE_CUT = 5306, error,
               "`{endpoint}` cut off its response: {reason}",
               explain "A SPARQL endpoint stopped partway through its response: it \
                        appended an error message, typically a timeout, or the response \
                        ends partway through a row.\n\n\
                        The rows before are not the complete result, so none of them are \
                        kept. For an import with a `where` clause, even the response to a \
                        request for a single combination of values was cut off.",
               hint "narrow the query";
        Unfetchable { url: String, reason: String }
            => UNFETCHABLE = 5401, error, "could not fetch `{url}`: {reason}",
               explain "A remote resource could not be fetched, either because no complete \
                        response arrived or because the server responded with an error \
                        status.";
        PartialResult { url: String, reason: String }
            => PARTIAL_RESULT = 5402, error,
               "`{url}` responded only in part: {reason}",
               explain "The server said in its status or headers that the response holds only \
                        part of the resource, for example because it stopped at its time \
                        limit or at the most rows it returns.\n\n\
                        Nothing of the response is kept. For an import with a `where` \
                        clause, even a request for a single combination of values was \
                        answered only in part.",
               hint "try again, or ask the server for less at once; for a SPARQL import, \
                     narrow the query or give it a `where` clause";
        Unreadable { resource: String, reason: String }
            => UNREADABLE = 5501, error, "could not read `{resource}`: {reason}",
               explain "A resource could not be opened or read.";
        Unwritable { resource: String, reason: String }
            => UNWRITABLE = 5502, error, "could not write `{resource}`: {reason}",
               explain "A resource could not be created or written.";
        InputUnreadable { reason: String }
            => INPUT_UNREADABLE = 5503, error, "could not read the resource: {reason}",
               explain "Reading a resource failed partway, for example because of \
                        malformed quoting, invalid UTF-8, a truncated row, or \
                        compressed bytes that end early.";
        OutputUnwritable { reason: String }
            => OUTPUT_UNWRITABLE = 5504, error, "could not write the resource: {reason}",
               explain "Writing a resource failed partway.";
        NotJson { reason: String }
            => NOT_JSON = 5505, error, "invalid JSON: {reason}",
               explain "The document of a JSON import is not valid JSON.";
        NotRecords { place: String }
            => NOT_RECORDS = 5506, error, "{place} is not an array of records",
               explain "A JSON import reads an array of records, one record per row. The \
                        document is not an array, or the value that the `path` option names \
                        inside it is not one.";
        RecordNotAnArray
            => RECORD_NOT_AN_ARRAY = 5514, error, "the first record is not an array",
               explain "A JSON import whose predicate has no known number of arguments takes \
                        that number from the first record of the resource, which must then be \
                        an array with one element per argument. The first record is not an \
                        array, for example because it is an object.",
               hint "name the keys of the columns with `columns`";
        NotABaseIri { base: String, reason: String }
            => NOT_A_BASE_IRI = 5507, error, "`{base}` is not a valid base IRI: {reason}",
               explain "The `base` option of an import is not an absolute IRI that \
                        relative IRIs can be resolved against.";
        UnsupportedColumnType { resource: String, data_type: String }
            => UNSUPPORTED_COLUMN_TYPE = 5508, error,
               "`{resource}` has a column of type `{data_type}`, which Nemo cannot read",
               explain "A column of a Parquet file has a type whose values Nemo cannot \
                        read.";
    }
}

impl IoError {
    /// Returns the diagnostic of a file that cannot be read, naming it as the resource.
    pub(crate) fn unreadable(path: &Path, reason: impl Display) -> Diagnostic {
        IoError::Unreadable {
            resource: path.display().to_string(),
            reason: reason.to_string(),
        }
        .diagnostic()
    }

    /// Returns the diagnostic of a file that cannot be written, naming it as the resource.
    pub(crate) fn unwritable(path: &Path, reason: impl Display) -> Diagnostic {
        IoError::Unwritable {
            resource: path.display().to_string(),
            reason: reason.to_string(),
        }
        .diagnostic()
    }

    /// Returns the diagnostic of a stream that cannot be read.
    pub(crate) fn input_unreadable(reason: impl Display) -> Diagnostic {
        IoError::InputUnreadable {
            reason: reason.to_string(),
        }
        .diagnostic()
    }

    /// Returns the diagnostic of a stream that cannot be written.
    pub(crate) fn output_unwritable(reason: impl Display) -> Diagnostic {
        IoError::OutputUnwritable {
            reason: reason.to_string(),
        }
        .diagnostic()
    }
}
