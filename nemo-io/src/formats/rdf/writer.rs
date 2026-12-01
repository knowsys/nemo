//! Writing rows of three or four columns as RDF serializations.

use std::{fmt, io::Write};

use oxrdfio::{RdfSerializer, WriterQuadSerializer};

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{IriRef, ValueRef},
};

use crate::{
    compression::Compression,
    error::IoError,
    file_format::RdfVariant,
    write::{RowSink, Writer, Written},
};

use super::DEFAULT_GRAPH;

/// The IRI of `rdf:type`.
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// The terms that RDF/XML has withdrawn, which it does not accept as the name of an element.
const RDF_XML_WITHDRAWN_TERMS: [&str; 3] = [
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#aboutEach",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#aboutEachPrefix",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#bagID",
];

/// The terms of the RDF/XML syntax, which RDF/XML cannot write as predicates.
const RDF_XML_SYNTAX_TERMS: [&str; 9] = [
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#Description",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#li",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#RDF",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#ID",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#about",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#parseType",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#resource",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#nodeID",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#datatype",
];

/// The options of an RDF resource for writing.
#[derive(Debug, Clone)]
pub struct RdfWriterOptions {
    /// The serialization variant.
    pub variant: RdfVariant,
    /// The base IRI, written into the serializations that can declare one.
    pub base: Option<String>,
    /// Prefix declarations, written into the serializations that abbreviate IRIs:
    /// Turtle, TriG and RDF/XML.
    pub prefixes: Vec<(String, String)>,
    /// The stream compression.
    pub compression: Compression,
}

impl RdfWriterOptions {
    /// Creates options for a variant, with no base, no prefixes, and
    /// auto-detected compression.
    pub fn new(variant: RdfVariant) -> Self {
        Self {
            variant,
            base: None,
            prefixes: Vec::new(),
            compression: Compression::Auto,
        }
    }
}

/// A writer of RDF statements.
///
/// Its rows have three columns, or four for the quad variants, with the graph *first*.
/// Values are written as terms:
/// - IRIs as named nodes, and nulls as blank nodes labeled by their numbers,
/// - strings and language strings as literals,
/// - every other scalar as a typed literal in its canonical lexical form.
///
/// A row with a value that has no term in its position, such as a predicate that is not an IRI,
/// a literal subject, a tuple or a map, is dropped and counted.
/// So is a row that RDF/XML cannot carry:
/// - a predicate that is a term of the RDF/XML syntax, or that RDF/XML cannot write as the name
///   of an element: one that does not end in a name that XML accepts,
///   as `http://example.org/1` does not, or one of the terms that RDF/XML has withdrawn,
/// - a class that cannot be the name of an element, in an `rdf:type` statement that is the
///   first of its subject,
/// - a literal with a character that XML does not allow, such as U+0001, or with a carriage
///   return, which XML reads back as a line feed.
#[derive(Debug, Clone)]
pub struct RdfWriter {
    /// The options of the written resources.
    options: RdfWriterOptions,
}

impl RdfWriter {
    /// Creates a writer with the given options.
    pub fn new(options: RdfWriterOptions) -> Self {
        Self { options }
    }
}

impl Writer for RdfWriter {
    type Sink<W: Write> = RdfSink<W>;

    fn compression(&self) -> Compression {
        self.options.compression
    }

    fn start<W: Write>(&self, target: W) -> Result<RdfSink<W>, Diagnostic> {
        let mut serializer = RdfSerializer::from_format(self.options.variant.format());
        for (name, iri) in &self.options.prefixes {
            // A prefix that the serialization cannot declare does not
            // fail the write. A format without abbreviations ignores
            // all prefixes.
            if let Ok(with) = serializer.clone().with_prefix(name, iri) {
                serializer = with;
            }
        }

        if let Some(base) = &self.options.base
            && let Ok(with) = serializer.clone().with_base_iri(base)
        {
            serializer = with;
        }

        Ok(RdfSink {
            quads: self.options.variant.quads(),
            width: self.options.variant.width(),
            xml: self.options.variant == RdfVariant::RdfXml,
            described: None,
            writer: serializer.for_writer(target),
            written: Written::default(),
        })
    }
}

/// The sink of the statements of one RDF resource, which writes each row as one statement.
pub struct RdfSink<W: Write> {
    /// Whether the statements are quads, whose rows start with the graph.
    quads: bool,
    /// The number of columns of a row.
    width: usize,
    /// Whether the statements are written as RDF/XML, which cannot carry every statement.
    xml: bool,
    /// The subject of the last statement written as RDF/XML, whose description is open.
    described: Option<oxrdf::NamedOrBlankNode>,
    /// The serializer of the statements.
    writer: WriterQuadSerializer<W>,
    /// The counts of the rows written and dropped so far.
    written: Written,
}

impl<W: Write> fmt::Debug for RdfSink<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RdfSink")
            .field("quads", &self.quads)
            .field("width", &self.width)
            .field("xml", &self.xml)
            .field("written", &self.written)
            .finish_non_exhaustive()
    }
}

impl<W: Write> RowSink for RdfSink<W> {
    /// Writes a row as one statement, or drops it if RDF does not allow one of its values in
    /// its position.
    ///
    /// # Panics
    ///
    /// Panics if the row does not have the variant's [width](RdfVariant::width).
    fn write_row(&mut self, row: &[ValueRef<'_>]) -> Result<(), Diagnostic> {
        assert_eq!(
            row.len(),
            self.width,
            "a row of an RDF export has the variant's number of columns"
        );

        let (graph, statement) = row.split_at(usize::from(self.quads));
        let graph_name = match graph.first() {
            None => Some(oxrdf::GraphName::DefaultGraph),
            Some(&graph) => graph_node(graph),
        };
        let quad = graph_name
            .zip(subject_node(statement[0]))
            .zip(predicate_node(statement[1]))
            .zip(object_term(statement[2]))
            .map(|(((graph_name, subject), predicate), object)| oxrdf::Quad {
                subject,
                predicate,
                object,
                graph_name,
            })
            .filter(|quad| !self.xml || self.fits_xml(quad));
        match quad {
            Some(quad) => {
                self.writer
                    .serialize_quad(&quad)
                    .map_err(IoError::output_unwritable)?;
                if self.xml {
                    self.described = Some(quad.subject);
                }

                self.written.rows += 1;
            }
            None => self.written.dropped += 1,
        }

        Ok(())
    }

    fn finish(self) -> Result<Written, Diagnostic> {
        self.writer
            .finish()
            .and_then(|mut target| target.flush())
            .map_err(IoError::output_unwritable)?;

        Ok(self.written)
    }
}

impl<W> RdfSink<W>
where
    W: Write,
{
    /// Returns whether RDF/XML can carry a statement that is written after the statements so
    /// far.
    ///
    /// The predicate becomes the name of an element.
    /// So does the class of an `rdf:type` statement that begins the description of its subject,
    /// unless the class is a term of the RDF/XML syntax.
    /// A literal becomes the text of an element.
    fn fits_xml(&self, quad: &oxrdf::Quad) -> bool {
        let predicate = quad.predicate.as_str();
        if RDF_XML_SYNTAX_TERMS.contains(&predicate) || !names_xml_element(predicate) {
            return false;
        }

        match &quad.object {
            oxrdf::Term::NamedNode(class) => {
                let names_description = predicate == RDF_TYPE
                    && self.described.as_ref() != Some(&quad.subject)
                    && !RDF_XML_SYNTAX_TERMS.contains(&class.as_str());

                !names_description || names_xml_element(class.as_str())
            }
            oxrdf::Term::Literal(literal) => literal.value().chars().all(is_xml_text_character),
            _ => true,
        }
    }
}

/// Returns whether RDF/XML can write an absolute IRI as the name of an element:
/// the IRI ends in a local name and is none of the terms that RDF/XML has withdrawn.
fn names_xml_element(iri: &str) -> bool {
    has_xml_local_name(iri) && !RDF_XML_WITHDRAWN_TERMS.contains(&iri)
}

/// Returns whether an absolute IRI ends in a name that XML accepts as the local name of an
/// element.
///
/// The name starts at the first character that can start a name,
/// among the characters of names at the end of the IRI.
fn has_xml_local_name(iri: &str) -> bool {
    iri.chars()
        .rev()
        .take_while(|&character| is_xml_name_character(character))
        .any(is_xml_name_start)
}

/// Returns whether a character can start a name without a colon in XML,
/// by its production [NameStartChar](https://www.w3.org/TR/xml/#NT-NameStartChar).
fn is_xml_name_start(character: char) -> bool {
    matches!(character,
        'A'..='Z'
        | '_'
        | 'a'..='z'
        | '\u{C0}'..='\u{D6}'
        | '\u{D8}'..='\u{F6}'
        | '\u{F8}'..='\u{2FF}'
        | '\u{370}'..='\u{37D}'
        | '\u{37F}'..='\u{1FFF}'
        | '\u{200C}'..='\u{200D}'
        | '\u{2070}'..='\u{218F}'
        | '\u{2C00}'..='\u{2FEF}'
        | '\u{3001}'..='\u{D7FF}'
        | '\u{F900}'..='\u{FDCF}'
        | '\u{FDF0}'..='\u{FFFD}'
        | '\u{10000}'..='\u{EFFFF}')
}

/// Returns whether a character can occur in a name without a colon in XML,
/// by its production [NameChar](https://www.w3.org/TR/xml/#NT-NameChar).
fn is_xml_name_character(character: char) -> bool {
    is_xml_name_start(character)
        || matches!(character,
            '-' | '.' | '0'..='9' | '\u{B7}' | '\u{300}'..='\u{36F}' | '\u{203F}'..='\u{2040}')
}

/// Returns whether RDF/XML keeps a character of a literal as it is:
/// a [Char](https://www.w3.org/TR/xml/#NT-Char) of XML other than the carriage return,
/// which XML reads as a line feed.
fn is_xml_text_character(character: char) -> bool {
    matches!(character,
        '\t' | '\n' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}')
}

/// Returns the node of a value in the subject or graph position.
///
/// An IRI becomes a named node, and a null a blank node labeled by its number.
/// Returns `None` for an invalid IRI and for any other value.
fn subject_node(value: ValueRef<'_>) -> Option<oxrdf::NamedOrBlankNode> {
    match value {
        ValueRef::Iri(iri) => oxrdf::NamedNode::new(iri.to_string()).map(Into::into).ok(),
        ValueRef::Null(_) => Some(
            oxrdf::BlankNode::new(format!("n{}", value.null_number().unwrap_or_default()))
                .expect("a numbered label is valid")
                .into(),
        ),
        _ => None,
    }
}

/// Returns the node of a value in the predicate position,
/// or `None` if the value is not a valid IRI.
fn predicate_node(value: ValueRef<'_>) -> Option<oxrdf::NamedNode> {
    match value {
        ValueRef::Iri(iri) => oxrdf::NamedNode::new(iri.to_string()).ok(),
        _ => None,
    }
}

/// Returns the graph name of a value in the graph position, as [subject_node] does for nodes.
///
/// [DEFAULT_GRAPH] becomes the default graph.
fn graph_node(value: ValueRef<'_>) -> Option<oxrdf::GraphName> {
    if matches!(value, ValueRef::Iri(iri) if iri == IriRef::new(DEFAULT_GRAPH)) {
        return Some(oxrdf::GraphName::DefaultGraph);
    }

    subject_node(value).map(|node| match node {
        oxrdf::NamedOrBlankNode::NamedNode(node) => oxrdf::GraphName::NamedNode(node),
        oxrdf::NamedOrBlankNode::BlankNode(node) => oxrdf::GraphName::BlankNode(node),
    })
}

/// Returns the term of a value in the object position:
/// a node as in the subject position, or a literal for any other scalar.
///
/// Returns `None` for tuples and maps, which have no RDF form.
pub(crate) fn object_term(value: ValueRef<'_>) -> Option<oxrdf::Term> {
    let typed = |lexical: String, datatype: &str| -> Option<oxrdf::Term> {
        oxrdf::NamedNode::new(datatype)
            .ok()
            .map(|datatype| oxrdf::Literal::new_typed_literal(lexical, datatype).into())
    };
    match value {
        ValueRef::Iri(_) | ValueRef::Null(_) => subject_node(value).map(|node| match node {
            oxrdf::NamedOrBlankNode::NamedNode(node) => oxrdf::Term::NamedNode(node),
            oxrdf::NamedOrBlankNode::BlankNode(node) => oxrdf::Term::BlankNode(node),
        }),
        ValueRef::String(text) => Some(oxrdf::Literal::new_simple_literal(text).into()),
        // The tag is well-formed and lowercase, as every language string's is. It may still
        // fail BCP 47, which limits subtags to eight characters, as Wikidata's `en-x-q59342809`
        // does, and is written all the same.
        ValueRef::LanguageString(value) => Some(
            oxrdf::Literal::new_language_tagged_literal_unchecked(value.text(), value.language())
                .into(),
        ),
        ValueRef::Boolean(boolean) => typed(boolean.to_string(), native_datatype(value)),
        ValueRef::Number(number) => typed(number.to_string(), native_datatype(value)),
        ValueRef::DateTime(lexical) => typed(lexical.to_string(), native_datatype(value)),
        ValueRef::Date(lexical) => typed(lexical.to_string(), native_datatype(value)),
        ValueRef::Time(lexical) => typed(lexical.to_string(), native_datatype(value)),
        ValueRef::Duration(lexical) => typed(lexical.to_string(), native_datatype(value)),
        ValueRef::Other(literal) => typed(literal.lexical().to_owned(), literal.datatype()),
        ValueRef::Triple(triple) => Some(todo!()),
        ValueRef::Tuple(_) | ValueRef::Map(_) => None,
    }
}

/// Returns the datatype IRI of a value of a native datatype, which is its domain's datatype.
fn native_datatype(value: ValueRef<'_>) -> &'static str {
    value
        .domain()
        .datatype_iri()
        .expect("a value of a native datatype has one")
}
