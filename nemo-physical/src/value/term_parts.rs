//! The parts of a value written in term syntax, and the forms in which its IRIs are written.
//!
//! A [TermPart] is a part with its role in the value that it belongs to,
//! and an [IriForm] says how the IRIs of a value are written.

use std::fmt;

use crate::value::{IriRef, NameKind, ValueDomain, is_builtin_name};

/// What a [TermPart] is in the written form of the value that it belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TermPartRole {
    /// What the value is written as, apart from the other roles:
    /// an IRI, a number with the suffix of a float or a double, a boolean, a null,
    /// a string in its quotes, and the lexical form of a typed literal in its quotes.
    Content,
    /// The language tag of a language-tagged string, with its `@`.
    Language,
    /// The datatype of a typed literal, written as an IRI is.
    Datatype,
    /// The IRI that labels a tuple or a map, written as an IRI is.
    Label,
    /// The brackets, commas and colons of a tuple or a map, with the spaces that follow them,
    /// and the `^^` before a datatype.
    Punctuation,
}

impl TermPartRole {
    /// Returns the name of the role in lower case, such as `content` or `punctuation`.
    pub fn name(self) -> &'static str {
        match self {
            TermPartRole::Content => "content",
            TermPartRole::Language => "language",
            TermPartRole::Datatype => "datatype",
            TermPartRole::Label => "label",
            TermPartRole::Punctuation => "punctuation",
        }
    }
}

/// A part of a value written in term syntax.
///
/// The texts of the parts of a value, one after the other, are the value in term syntax.
/// So `stop("Hbf", 1)` has the parts `stop`, `(`, `"Hbf"`, `, `, `1` and `)`.
/// Each part belongs to one value, the tuple or one of its elements here:
/// `stop` is the label of a tuple, `"Hbf"` the content of a string, and `1` that of an integer.
/// [ValueRef::term_parts](crate::value::ValueRef::term_parts) returns the parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermPart {
    /// The domain of the value that the part belongs to.
    ///
    /// A part of an element of a tuple or a map belongs to the element.
    pub domain: ValueDomain,
    /// What the part is in the written form of that value.
    pub role: TermPartRole,
    /// The part as it is written.
    pub text: String,
    /// The IRI that the part names, if it is the content of an IRI, a label or a datatype.
    pub iri: Option<String>,
}

/// How term syntax writes the IRIs of a value, including the labels of tuples and maps.
///
/// A datatype is written in angle brackets, or under a prefix if the form is
/// [Abbreviated](Self::Abbreviated).
#[derive(Debug, Clone, Copy)]
pub enum IriForm<'a> {
    /// Without angle brackets where the IRI [writes bare](IriRef::writes_bare),
    /// and in angle brackets otherwise.
    ///
    /// A label that is the [name of a builtin](is_builtin_name) keeps its brackets,
    /// since it would be read as a call.
    Bare,
    /// In angle brackets.
    Bracketed,
    /// Abbreviated by the given declarations, as [IriAbbreviations] describes.
    Abbreviated(&'a IriAbbreviations),
}

impl IriForm<'_> {
    /// Hands an IRI to a sink as one part of a value of the given domain:
    /// the content of an IRI, a label or a datatype.
    pub(crate) fn write(
        self,
        sink: &mut impl TermSink,
        domain: ValueDomain,
        role: TermPartRole,
        iri: IriRef<'_>,
    ) -> fmt::Result {
        match self {
            IriForm::Bare if iri.writes_bare() && admits_bare(role, iri.local()) => {
                sink.part(domain, role, iri, Some(iri))
            }
            IriForm::Abbreviated(abbreviations) => {
                let text = iri.to_cow();
                match abbreviations.short(&text, role) {
                    Some(short) => sink.part(domain, role, short, Some(iri)),
                    None => sink.part(domain, role, iri.bracketed(), Some(iri)),
                }
            }
            IriForm::Bare | IriForm::Bracketed => {
                sink.part(domain, role, iri.bracketed(), Some(iri))
            }
        }
    }
}

/// Returns whether an IRI in the given role may be a bare name, given a name that
/// [writes bare](IriRef::writes_bare).
///
/// The content of an IRI may.
/// A label may unless it is the [name of a builtin](is_builtin_name),
/// which would be read as a call, and a datatype is never written bare.
fn admits_bare(role: TermPartRole, name: &str) -> bool {
    match role {
        TermPartRole::Content => true,
        TermPartRole::Label => !is_builtin_name(name),
        _ => false,
    }
}

/// The declarations by which a program abbreviates IRIs:
/// its base IRI, and the prefixes that stand for the beginnings of IRIs.
///
/// Under them, an IRI is written in the first of these forms that it has:
/// 1. as a prefixed name `prefix:local`, if the IRI begins with what a prefix stands for
///    and the rest is a [local name](NameKind::Local).
///    Of several such prefixes, the one that stands for the longest beginning is used,
///    and of those with the same beginning the first by name.
///    A prefix named `_` is not used, since `_:name` is read as a blank node.
/// 2. as a bare name, if the IRI is the base IRI followed by that name,
///    or the name itself if there is no base IRI.
///    `_`, `true` and `false` are not written bare,
///    nor is a label that is the [name of a builtin](is_builtin_name).
/// 3. in angle brackets.
///
/// A datatype has only the first and the last form.
/// A program with these declarations reads each form back as the same IRI.
///
/// # Example
///
/// ```
/// use nemo_physical::value::{DataValue, IriAbbreviations, IriForm};
///
/// let abbreviations =
///     IriAbbreviations::new(Some("http://example.org/"), [("wd", "http://wikidata.org/")]);
/// let written = |iri: &str| -> String {
///     DataValue::iri(iri)
///         .as_ref()
///         .term_parts(IriForm::Abbreviated(&abbreviations))
///         .into_iter()
///         .map(|part| part.text)
///         .collect()
/// };
///
/// assert_eq!(written("http://wikidata.org/Q42"), "wd:Q42");
/// assert_eq!(written("http://example.org/alice"), "alice");
/// assert_eq!(written("alice"), "<alice>");
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IriAbbreviations {
    /// The base IRI, which a bare name is appended to.
    base: Option<String>,
    /// The prefixes, those that stand for the longest beginnings first, and then by name.
    prefixes: Vec<Prefix>,
}

/// A prefix, as `@prefix` declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Prefix {
    /// The name that is written before the `:`.
    name: String,
    /// The beginning of an IRI that the prefix stands for.
    namespace: String,
}

impl IriAbbreviations {
    /// Creates the abbreviations of a base IRI and of prefixes,
    /// each given as its name and the beginning of an IRI that it stands for.
    pub fn new<N, I>(base: Option<&str>, prefixes: impl IntoIterator<Item = (N, I)>) -> Self
    where
        N: Into<String>,
        I: Into<String>,
    {
        // `_:name` is read as a blank node, so a prefix of that name abbreviates nothing.
        let mut prefixes: Vec<Prefix> = prefixes
            .into_iter()
            .map(|(name, namespace)| Prefix {
                name: name.into(),
                namespace: namespace.into(),
            })
            .filter(|prefix| prefix.name != "_")
            .collect();
        prefixes.sort_by(|left, right| {
            right
                .namespace
                .len()
                .cmp(&left.namespace.len())
                .then_with(|| left.name.cmp(&right.name))
        });

        Self {
            base: base.map(str::to_owned),
            prefixes,
        }
    }

    /// Returns the prefixed or bare name that stands for an IRI in the given role,
    /// or `None` if only angle brackets write it.
    fn short<'a>(&'a self, iri: &'a str, role: TermPartRole) -> Option<ShortIri<'a>> {
        let prefixed = self.prefixes.iter().find_map(|prefix| {
            let local = iri.strip_prefix(prefix.namespace.as_str())?;

            NameKind::Local.admits(local).then_some(ShortIri::Prefixed {
                prefix: &prefix.name,
                local,
            })
        });
        if prefixed.is_some() {
            return prefixed;
        }

        let name = iri.strip_prefix(self.base.as_deref().unwrap_or_default())?;
        let bare = IriRef::new(name).writes_bare() && admits_bare(role, name);

        bare.then_some(ShortIri::Bare(name))
    }
}

/// A name that stands for an IRI under [IriAbbreviations].
enum ShortIri<'a> {
    /// A prefixed name.
    Prefixed {
        /// The name of the prefix.
        prefix: &'a str,
        /// The local name after the `:`.
        local: &'a str,
    },
    /// A bare name.
    Bare(&'a str),
}

impl fmt::Display for ShortIri<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShortIri::Prefixed { prefix, local } => write!(f, "{prefix}:{local}"),
            ShortIri::Bare(name) => f.write_str(name),
        }
    }
}

/// A receiver of the parts of a term, in the order in which they are written.
pub(crate) trait TermSink {
    /// Takes the next part: the domain of the value that it belongs to, its role, its text,
    /// and the IRI that it names, if it names one.
    fn part(
        &mut self,
        domain: ValueDomain,
        role: TermPartRole,
        text: impl fmt::Display,
        iri: Option<IriRef<'_>>,
    ) -> fmt::Result;
}

/// The sink that writes the text of each part to a formatter, which gives the term as one text.
pub(crate) struct TermText<'a, 'f>(pub(crate) &'a mut fmt::Formatter<'f>);

impl TermSink for TermText<'_, '_> {
    fn part(
        &mut self,
        _domain: ValueDomain,
        _role: TermPartRole,
        text: impl fmt::Display,
        _iri: Option<IriRef<'_>>,
    ) -> fmt::Result {
        // A part is written without the options of the formatter, such as a width,
        // which are for the term as a whole. A formatter without options writes the part
        // itself, which saves a formatter per part.
        if has_options(self.0) {
            write!(self.0, "{text}")
        } else {
            text.fmt(self.0)
        }
    }
}

/// Returns whether a formatter has an option that changes how a text is written:
/// a width, a precision, a sign or an alternate form.
fn has_options(formatter: &fmt::Formatter<'_>) -> bool {
    formatter.width().is_some()
        || formatter.precision().is_some()
        || formatter.sign_plus()
        || formatter.sign_minus()
        || formatter.alternate()
        || formatter.sign_aware_zero_pad()
}

/// The sink that keeps the parts.
#[derive(Debug, Default)]
pub(crate) struct CollectedParts(Vec<TermPart>);

impl CollectedParts {
    /// Returns the parts collected so far.
    pub(crate) fn into_parts(self) -> Vec<TermPart> {
        self.0
    }
}

impl TermSink for CollectedParts {
    fn part(
        &mut self,
        domain: ValueDomain,
        role: TermPartRole,
        text: impl fmt::Display,
        iri: Option<IriRef<'_>>,
    ) -> fmt::Result {
        self.0.push(TermPart {
            domain,
            role,
            text: text.to_string(),
            iri: iri.map(|iri| iri.to_string()),
        });
        Ok(())
    }
}

/// A text in double quotes, with `\`, `"` and the line breaks `\n` and `\r` escaped.
///
/// The text is then read back exactly, line endings included.
pub(crate) struct Quoted<'a>(pub(crate) &'a str);

impl fmt::Display for Quoted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"")?;
        for character in self.0.chars() {
            match character {
                '\\' => f.write_str("\\\\")?,
                '"' => f.write_str("\\\"")?,
                '\n' => f.write_str("\\n")?,
                '\r' => f.write_str("\\r")?,
                other => write!(f, "{other}")?,
            }
        }
        f.write_str("\"")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::value::{DataValue, MapValue, TupleValue};

    /// The XSD namespace.
    const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

    /// Returns values of every kind that term syntax writes differently.
    fn samples() -> Vec<DataValue> {
        let typed = |datatype: &str, lexical: &str| {
            DataValue::typed_literal(&format!("{XSD}{datatype}"), lexical).expect(lexical)
        };
        let inner = DataValue::tuple(TupleValue::new(vec![DataValue::integer(1)]));

        vec![
            DataValue::iri("alice"),
            DataValue::iri("http://example.org/a b"),
            DataValue::iri("true"),
            DataValue::string("say \"hi\"\n"),
            DataValue::language_string("hallo", "de").expect("the tag is well-formed"),
            DataValue::boolean(true),
            DataValue::integer(-7),
            DataValue::decimal_from_lexical("1.5").expect("it is a decimal"),
            DataValue::float(2.5_f32),
            DataValue::double(1000.0),
            DataValue::double(f64::INFINITY),
            typed("date", "2024-03-01"),
            typed("gYear", "2024"),
            DataValue::null(5),
            DataValue::tuple(TupleValue::new(vec![inner.clone()])),
            DataValue::tuple(TupleValue::labeled(
                "SUM",
                vec![DataValue::iri("http://example.org/a"), inner],
            )),
            DataValue::map(
                MapValue::labeled(
                    "server",
                    [(DataValue::iri("host"), DataValue::string("localhost"))],
                )
                .expect("the keys differ"),
            ),
        ]
    }

    /// Returns the texts of the parts of a value, one after the other.
    fn joined(value: &DataValue, iris: IriForm<'_>) -> String {
        value
            .as_ref()
            .term_parts(iris)
            .into_iter()
            .map(|part| part.text)
            .collect()
    }

    /// The parts of a value are the value as `Display` writes it, and with every IRI in angle
    /// brackets as `bracketed` writes it.
    #[test]
    fn the_parts_of_a_value_are_its_written_form() {
        for value in samples() {
            assert_eq!(joined(&value, IriForm::Bare), value.to_string());
            assert_eq!(
                joined(&value, IriForm::Bracketed),
                value.as_ref().bracketed().to_string()
            );
        }
    }

    /// The options of a formatter, such as a width or a sign, do not change how a value is
    /// written.
    #[test]
    fn a_value_is_written_the_same_under_the_options_of_a_formatter() {
        for value in samples() {
            let written = value.to_string();
            assert_eq!(format!("{value:>60}"), written);
            assert_eq!(format!("{value:+.2}"), written);
            assert_eq!(format!("{value:#}"), written);
            assert_eq!(format!("{:08}", value.as_ref().bracketed()), {
                value.as_ref().bracketed().to_string()
            });
        }
    }

    /// Returns a part without an IRI.
    fn part(domain: ValueDomain, role: TermPartRole, text: &str) -> TermPart {
        TermPart {
            domain,
            role,
            text: text.to_owned(),
            iri: None,
        }
    }

    /// Returns a part that names an IRI.
    fn naming(domain: ValueDomain, role: TermPartRole, text: &str, iri: &str) -> TermPart {
        TermPart {
            iri: Some(iri.to_owned()),
            ..part(domain, role, text)
        }
    }

    /// Each part has the domain of its value and its role in it,
    /// and a part that names an IRI has that IRI.
    #[test]
    fn a_part_has_its_domain_its_role_and_the_iri_that_it_names() {
        use TermPartRole::{Content, Datatype, Label, Language, Punctuation};

        let parts = |value: DataValue| value.as_ref().term_parts(IriForm::Bare);

        let date = format!("{XSD}date");
        assert_eq!(
            parts(DataValue::typed_literal(&date, "2024-03-01").expect("it is a date")),
            [
                part(ValueDomain::Date, Content, "\"2024-03-01\""),
                part(ValueDomain::Date, Punctuation, "^^"),
                naming(ValueDomain::Date, Datatype, &format!("<{date}>"), &date),
            ]
        );
        assert_eq!(
            parts(DataValue::language_string("hallo", "de").expect("the tag is well-formed")),
            [
                part(ValueDomain::LanguageString, Content, "\"hallo\""),
                part(ValueDomain::LanguageString, Language, "@de"),
            ]
        );
        assert_eq!(
            parts(DataValue::tuple(TupleValue::labeled(
                "stop",
                vec![DataValue::iri("http://example.org/a"), DataValue::null(3)],
            ))),
            [
                naming(ValueDomain::Tuple, Label, "stop", "stop"),
                part(ValueDomain::Tuple, Punctuation, "("),
                naming(
                    ValueDomain::Iri,
                    Content,
                    "<http://example.org/a>",
                    "http://example.org/a"
                ),
                part(ValueDomain::Tuple, Punctuation, ", "),
                part(ValueDomain::Null, Content, "_:3"),
                part(ValueDomain::Tuple, Punctuation, ")"),
            ]
        );
    }

    /// The content of a number has the domain of the number,
    /// which tells an integer from a decimal, a float and a double.
    #[test]
    fn the_content_of_a_number_has_its_domain() {
        let domain_of = |value: DataValue| {
            let parts = value.as_ref().term_parts(IriForm::Bare);
            assert_eq!(parts.len(), 1, "{parts:?}");
            assert_eq!(parts[0].role, TermPartRole::Content);

            parts[0].domain
        };

        assert_eq!(domain_of(DataValue::integer(-7)), ValueDomain::Integer);
        assert_eq!(
            domain_of(DataValue::decimal_from_lexical("1.5").expect("it is a decimal")),
            ValueDomain::Decimal
        );
        assert_eq!(domain_of(DataValue::float(2.5_f32)), ValueDomain::Float);
        assert_eq!(domain_of(DataValue::double(1000.0)), ValueDomain::Double);
    }

    /// A part of a value in a tuple or a map belongs to that value,
    /// so the brackets of a tuple in a tuple are parts of their own tuples.
    #[test]
    fn a_part_belongs_to_the_innermost_value_around_it() {
        let inner = DataValue::tuple(TupleValue::new(vec![DataValue::integer(1)]));
        let outer = DataValue::map(
            MapValue::new([(DataValue::string("k"), inner)]).expect("the keys differ"),
        );

        let described: Vec<(ValueDomain, String)> = outer
            .as_ref()
            .term_parts(IriForm::Bare)
            .into_iter()
            .map(|part| (part.domain, part.text))
            .collect();
        let expected = [
            (ValueDomain::Map, "{"),
            (ValueDomain::String, "\"k\""),
            (ValueDomain::Map, ": "),
            (ValueDomain::Tuple, "("),
            (ValueDomain::Integer, "1"),
            (ValueDomain::Tuple, ","),
            (ValueDomain::Tuple, ")"),
            (ValueDomain::Map, "}"),
        ]
        .map(|(domain, text)| (domain, text.to_owned()));
        assert_eq!(described, expected);
    }

    /// Under abbreviations, an IRI is a prefixed name, a bare name under the base IRI,
    /// or in angle brackets, in this order.
    #[test]
    fn an_iri_is_written_as_a_prefixed_name_before_a_bare_name() {
        let abbreviations = IriAbbreviations::new(
            Some("http://example.org/"),
            [
                ("ex", "http://example.org/"),
                ("sub", "http://example.org/sub/"),
                ("", "http://default.org/"),
            ],
        );
        let written =
            |iri: &str| joined(&DataValue::iri(iri), IriForm::Abbreviated(&abbreviations));

        // The prefix that stands for the longest beginning is used.
        assert_eq!(written("http://example.org/sub/a"), "sub:a");
        assert_eq!(written("http://example.org/a"), "ex:a");
        assert_eq!(written("http://example.org/42"), "ex:42");
        assert_eq!(written("http://default.org/a"), ":a");
        // The rest is no local name, so only a shorter prefix or the brackets write it.
        assert_eq!(
            written("http://example.org/sub/a/b"),
            "<http://example.org/sub/a/b>"
        );
        // A bare name stands for the base IRI followed by the name.
        assert_eq!(written("alice"), "<alice>");
        assert_eq!(written("http://other.org/a"), "<http://other.org/a>");
    }

    /// Without prefixes, an IRI under the base IRI is a bare name, except a name that term
    /// syntax reads otherwise, and a label that names a builtin.
    #[test]
    fn a_bare_name_stands_for_the_base_iri_and_the_name() {
        let based = IriAbbreviations::new(Some("http://b/"), [] as [(&str, &str); 0]);
        let plain = IriAbbreviations::default();
        let labeled = |label: &str| {
            DataValue::tuple(TupleValue::labeled(
                label,
                vec![DataValue::iri("http://b/a")],
            ))
        };

        assert_eq!(
            joined(&DataValue::iri("http://b/a"), IriForm::Abbreviated(&based)),
            "a"
        );
        assert_eq!(
            joined(
                &DataValue::iri("http://b/true"),
                IriForm::Abbreviated(&based)
            ),
            "<http://b/true>"
        );
        assert_eq!(
            joined(&labeled("http://b/stop"), IriForm::Abbreviated(&based)),
            "stop(a)"
        );
        assert_eq!(
            joined(&labeled("http://b/SUM"), IriForm::Abbreviated(&based)),
            "<http://b/SUM>(a)"
        );

        // Without a base IRI, a bare name stands for the IRI with its text.
        for value in samples() {
            assert_eq!(
                joined(&value, IriForm::Abbreviated(&plain)),
                value.to_string()
            );
        }
    }

    /// A prefix named `_` abbreviates nothing, since `_:a` is read as a blank node.
    #[test]
    fn the_prefix_of_blank_nodes_abbreviates_nothing() {
        let abbreviations = IriAbbreviations::new(None, [("_", "http://u/"), ("u", "http://u/x/")]);
        let written =
            |iri: &str| joined(&DataValue::iri(iri), IriForm::Abbreviated(&abbreviations));

        assert_eq!(written("http://u/a"), "<http://u/a>");
        assert_eq!(written("http://u/x/a"), "u:a");
    }

    /// A datatype is written under a prefix, and never as a bare name.
    #[test]
    fn a_datatype_is_written_under_a_prefix() {
        let prefixed = IriAbbreviations::new(None, [("xsd", XSD)]);
        let based = IriAbbreviations::new(Some(XSD), [] as [(&str, &str); 0]);
        let date = DataValue::typed_literal(&format!("{XSD}date"), "2024-03-01").expect("a date");

        assert_eq!(
            joined(&date, IriForm::Abbreviated(&prefixed)),
            "\"2024-03-01\"^^xsd:date"
        );
        assert_eq!(
            joined(&date, IriForm::Abbreviated(&based)),
            date.to_string()
        );
    }
}
