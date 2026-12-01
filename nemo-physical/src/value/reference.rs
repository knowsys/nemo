//! Borrowed views of data values.

use std::{
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    ops::{Add, Div, Mul, Neg, Rem, Sub},
};

use crate::{
    dictionary::{TermId, TermLane},
    value::{
        DataValue, Date, DateTime, DomainSet, Duration, EvaluationError, IriRef, LanguageStringRef,
        MapRef, NumberRef, OtherLiteralRef, Time, TupleRef, ValueDomain,
        term_parts::{CollectedParts, IriForm, Quoted, TermPart, TermPartRole, TermSink, TermText},
    },
};

/// A borrowed data value, such as an IRI, a string, a number, a dateTime or a tuple.
///
/// Its owned form is [DataValue].
#[derive(Debug, Clone, Copy)]
pub enum ValueRef<'a> {
    /// An [IRI](https://www.w3.org/TR/rdf11-concepts/#section-IRIs), which names an RDF resource.
    Iri(IriRef<'a>),
    /// A plain string,
    /// the value of an [`xsd:string`](https://www.w3.org/TR/xmlschema11-2/#string) literal.
    String(&'a str),
    /// A
    /// [language-tagged string](https://www.w3.org/TR/rdf11-concepts/#dfn-language-tagged-string),
    /// the value of an `rdf:langString` literal.
    LanguageString(LanguageStringRef<'a>),
    /// A boolean,
    /// the value of an [`xsd:boolean`](https://www.w3.org/TR/xmlschema11-2/#boolean) literal.
    Boolean(bool),
    /// A number of any numeric domain.
    Number(NumberRef<'a>),
    /// An instant with an optional timezone offset,
    /// the value of an [`xsd:dateTime`](https://www.w3.org/TR/xmlschema11-2/#dateTime) literal.
    DateTime(DateTime),
    /// A calendar day with an optional timezone offset,
    /// the value of an [`xsd:date`](https://www.w3.org/TR/xmlschema11-2/#date) literal.
    Date(Date),
    /// A time of day with an optional timezone offset,
    /// the value of an [`xsd:time`](https://www.w3.org/TR/xmlschema11-2/#time) literal.
    Time(Time),
    /// A duration of any of the three duration domains,
    /// the value of an [`xsd:duration`](https://www.w3.org/TR/xmlschema11-2/#duration) literal
    /// or of a literal of a datatype derived from it.
    Duration(Duration),
    /// A null, identified by its id.
    Null(u64),
    /// A tuple, a structured value with no RDF counterpart.
    Tuple(TupleRef<'a>),
    /// A map, a structured value with no RDF counterpart.
    Map(MapRef<'a>),
    /// A [literal](https://www.w3.org/TR/rdf11-concepts/#section-Graph-Literal)
    /// of a datatype without native support in this crate.
    Other(OtherLiteralRef<'a>),
    /// A triple.
    Triple(TupleRef<'a>),
}

impl<'a> ValueRef<'a> {
    /// Returns the domain of this value.
    pub fn domain(self) -> ValueDomain {
        match self {
            ValueRef::Iri(_) => ValueDomain::Iri,
            ValueRef::String(_) => ValueDomain::String,
            ValueRef::LanguageString { .. } => ValueDomain::LanguageString,
            ValueRef::Boolean(_) => ValueDomain::Boolean,
            ValueRef::Number(value) => value.domain(),
            ValueRef::DateTime(_) => ValueDomain::DateTime,
            ValueRef::Date(_) => ValueDomain::Date,
            ValueRef::Time(_) => ValueDomain::Time,
            ValueRef::Duration(value) => value.domain(),
            ValueRef::Null(_) => ValueDomain::Null,
            ValueRef::Tuple(_) => ValueDomain::Tuple,
            ValueRef::Map(_) => ValueDomain::Map,
            ValueRef::Triple(_) => ValueDomain::Tuple,
            ValueRef::Other { .. } => ValueDomain::Other,
        }
    }

    /// Returns the datatype IRI of this value,
    /// or `None` for a value that is not a literal, such as an IRI, a null or a tuple.
    pub fn datatype_iri(self) -> Option<&'a str> {
        match self {
            ValueRef::Other(literal) => Some(literal.datatype()),
            _ => self.domain().datatype_iri(),
        }
    }

    /// Returns the number that is written after `_:` for a null,
    /// or `None` for any other value.
    ///
    /// The nulls that the engine creates are numbered from 0 in order of creation.
    /// Any other null is numbered by its id.
    pub fn null_number(self) -> Option<u64> {
        let ValueRef::Null(id) = self else {
            return None;
        };
        Some(match TermId::from_raw(id).decompose() {
            Some((TermLane::Null, index)) => index,
            _ => id,
        })
    }

    /// Returns the effective boolean value of this value,
    /// as SPARQL defines its [EBV](https://www.w3.org/TR/sparql12-query/#ebv).
    ///
    /// - A boolean is its own effective boolean value.
    /// - A number is false exactly if it is zero or NaN.
    /// - A plain or language-tagged string is false exactly if it is empty.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for every other value.
    pub fn effective_boolean_value(self) -> Result<bool, EvaluationError> {
        match self {
            ValueRef::Boolean(value) => Ok(value),
            ValueRef::Number(NumberRef::Float(value)) => {
                Ok(!(value.is_nan() || value.get() == 0.0))
            }
            ValueRef::Number(NumberRef::Double(value)) => {
                Ok(!(value.is_nan() || value.get() == 0.0))
            }
            ValueRef::Number(value) => Ok(!value.is_zero()),
            ValueRef::String(value) => Ok(!value.is_empty()),
            ValueRef::LanguageString(value) => Ok(!value.text().is_empty()),
            _ => Err(EvaluationError::TypeMismatch),
        }
    }

    /// Returns an owned copy of the value.
    ///
    /// This allocates for the borrowed content.
    pub fn to_owned(self) -> DataValue {
        DataValue::from_ref(self)
    }

    /// Returns whether two values are equal by value.
    ///
    /// - Numbers of all numeric domains are compared by value, so `1` equals `1.0d`.
    /// - DateTimes, dates and times are compared by value, across timezone offsets.
    /// - Durations are equal if they are the same value, whatever their domains.
    /// - Tuples with the same label and length are compared element by element,
    ///   and maps with the same label and keys value by value.
    ///   They are equal if every pair is, and unequal if some pair is.
    /// - Any other two values are equal if they are the same term, and unequal otherwise,
    ///   except two literals of which one has a datatype without native support:
    ///   whether such a literal has the value of another literal cannot be told.
    ///
    /// This follows the `=` operator of SPARQL 1.2 and its
    /// [`sameValue`](https://www.w3.org/TR/sparql12-query/#func-sameValue),
    /// with tuples and maps compared as it compares triple terms.
    ///
    /// # Errors
    ///
    /// Returns [Incomparable](EvaluationError::Incomparable)
    /// for two literals that are different terms, if one of them has a datatype without
    /// native support,
    /// and for two tuples or maps with such a pair of elements and no unequal pair.
    pub fn value_eq(self, other: Self) -> Result<bool, EvaluationError> {
        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => return Ok(left.value_eq(right)),
            (ValueRef::DateTime(left), ValueRef::DateTime(right)) => {
                return Ok(left.value_eq(right));
            }
            (ValueRef::Date(left), ValueRef::Date(right)) => return Ok(left.value_eq(right)),
            (ValueRef::Time(left), ValueRef::Time(right)) => return Ok(left.value_eq(right)),
            // A duration is its own value, whichever of the three domains it is in.
            (ValueRef::Duration(left), ValueRef::Duration(right)) => return Ok(left == right),
            (ValueRef::Tuple(left), ValueRef::Tuple(right)) => {
                if left.label() != right.label() || left.len() != right.len() {
                    return Ok(false);
                }

                let elements = left.elements().zip(right.elements());

                return all_equal(elements.map(|(left, right)| left.value_eq(right)));
            }
            // The pairs of both maps are sorted by key in term order, so they are walked in step.
            (ValueRef::Map(left), ValueRef::Map(right)) => {
                if left.label() != right.label() || left.len() != right.len() {
                    return Ok(false);
                }

                let pairs = left.pairs().zip(right.pairs());

                return all_equal(pairs.map(|((left_key, left), (right_key, right))| {
                    if left_key == right_key {
                        left.value_eq(right)
                    } else {
                        Ok(false)
                    }
                }));
            }
            _ => {}
        }

        if self == other {
            return Ok(true);
        }

        // Two literals that are different terms have different values,
        // unless one has a datatype without native support, whose values are not known.
        let (left, right) = (self.domain(), other.domain());
        let literals = DomainSet::LITERAL.contains(left) && DomainSet::LITERAL.contains(right);
        if literals && (left == ValueDomain::Other || right == ValueDomain::Other) {
            return Err(EvaluationError::Incomparable);
        }

        Ok(false)
    }

    /// Returns the order of two values by value, as XPath's `op:numeric-less-than` and its kin
    /// define it, or `None` if the order is undefined.
    ///
    /// - Numbers of all numeric domains are ordered by value.
    /// - Plain strings are ordered by code point, and `false` comes before `true`.
    /// - DateTimes, dates and times are ordered by XSD's partial order.
    /// - Durations are ordered by length if they [share a kind](Duration::shares_kind).
    /// - Tuples with the same label and length are ordered element by element.
    ///
    /// The order is undefined for a NaN,
    /// and for a dateTime, date or time with a timezone offset and one without
    /// that are too close to be ordered.
    ///
    /// # Errors
    ///
    /// Returns [Incomparable](EvaluationError::Incomparable) for every other pair of values.
    pub fn value_cmp(self, other: Self) -> Result<Option<Ordering>, EvaluationError> {
        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => Ok(left.value_cmp(right)),
            (ValueRef::DateTime(left), ValueRef::DateTime(right)) => Ok(left.value_cmp(right)),
            (ValueRef::Date(left), ValueRef::Date(right)) => Ok(left.value_cmp(right)),
            (ValueRef::Time(left), ValueRef::Time(right)) => Ok(left.value_cmp(right)),
            (ValueRef::Duration(left), ValueRef::Duration(right)) if left.shares_kind(right) => {
                Ok(left.value_cmp(right))
            }
            (ValueRef::Boolean(left), ValueRef::Boolean(right)) => Ok(Some(left.cmp(&right))),
            (ValueRef::String(left), ValueRef::String(right)) => Ok(Some(left.cmp(right))),
            (ValueRef::Tuple(left), ValueRef::Tuple(right)) => {
                if left.label() != right.label() || left.len() != right.len() {
                    return Err(EvaluationError::Incomparable);
                }
                for (left, right) in left.elements().zip(right.elements()) {
                    match left.value_cmp(right)? {
                        Some(Ordering::Equal) => continue,
                        decided => return Ok(decided),
                    }
                }
                Ok(Some(Ordering::Equal))
            }
            _ => Err(EvaluationError::Incomparable),
        }
    }
}

/// Returns whether every one of the given comparisons holds,
/// as a conjunction in SPARQL's three-valued logic:
/// a comparison that does not hold decides, also beside one that fails,
/// and otherwise the first failure is the result.
fn all_equal(
    comparisons: impl Iterator<Item = Result<bool, EvaluationError>>,
) -> Result<bool, EvaluationError> {
    let mut failure = None;
    for comparison in comparisons {
        match comparison {
            Ok(true) => {}
            Ok(false) => return Ok(false),
            Err(error) => failure = failure.or(Some(error)),
        }
    }

    failure.map_or(Ok(true), Err)
}

/// Returns the two values as numbers,
/// or [TypeMismatch](EvaluationError::TypeMismatch) if one of them is not a number.
fn numbers<'a>(
    left: ValueRef<'a>,
    right: ValueRef<'a>,
) -> Result<(NumberRef<'a>, NumberRef<'a>), EvaluationError> {
    match (left, right) {
        (ValueRef::Number(left), ValueRef::Number(right)) => Ok((left, right)),
        _ => Err(EvaluationError::TypeMismatch),
    }
}

impl Add for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the sum of two values:
    ///
    /// - of two numbers, `op:numeric-add`;
    /// - of two durations that [share a kind](Duration::shares_kind),
    ///   `op:add-dayTimeDurations` and `op:add-yearMonthDurations`;
    /// - of a dateTime, date or time and a duration, in either order,
    ///   `op:add-dayTimeDuration-to-dateTime` and its kin.
    ///
    /// A time can only be moved by a dayTimeDuration.
    /// A dateTime or a date can also be moved by a duration with both months and seconds:
    /// XSD defines this addition, but XPath leaves it out.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for any other pair,
    /// [Overflow](EvaluationError::Overflow) for a temporal result beyond the value space,
    /// and the errors of the [sum of numbers](NumberRef::add).
    fn add(self, other: Self) -> Self::Output {
        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => left + right,
            (ValueRef::Duration(left), ValueRef::Duration(right)) => {
                durations(left, right, Duration::checked_add)
            }
            (point, ValueRef::Duration(duration)) | (ValueRef::Duration(duration), point) => {
                shifted(point, duration)
            }
            _ => Err(EvaluationError::TypeMismatch),
        }
    }
}

impl Sub for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the difference of two values:
    ///
    /// - of two numbers, `op:numeric-subtract`;
    /// - of two durations that share a kind, `op:subtract-dayTimeDurations` and its kin;
    /// - of a dateTime, date or time and a duration,
    ///   `op:subtract-dayTimeDuration-from-dateTime` and its kin;
    /// - of two dateTimes, two dates or two times, which is a dayTimeDuration,
    ///   `op:subtract-dateTimes` and its kin.
    ///
    /// # Errors
    ///
    /// Returns the errors of [addition](ValueRef::add),
    /// and [Incomparable](EvaluationError::Incomparable)
    /// for a dateTime, date or time with a timezone offset and one without,
    /// which have no distance.
    fn sub(self, other: Self) -> Self::Output {
        let distance = |duration: Option<Duration>| {
            duration
                .map(DataValue::duration)
                .ok_or(EvaluationError::Incomparable)
        };

        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => left - right,
            (ValueRef::Duration(left), ValueRef::Duration(right)) => {
                durations(left, right, Duration::checked_sub)
            }
            (point, ValueRef::Duration(duration)) => shifted(
                point,
                duration.checked_neg().ok_or(EvaluationError::Overflow)?,
            ),
            (ValueRef::DateTime(left), ValueRef::DateTime(right)) => {
                distance(left.duration_since(right))
            }
            (ValueRef::Date(left), ValueRef::Date(right)) => distance(left.duration_since(right)),
            (ValueRef::Time(left), ValueRef::Time(right)) => distance(left.duration_since(right)),
            _ => Err(EvaluationError::TypeMismatch),
        }
    }
}

impl Mul for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the product of two values:
    ///
    /// - of two numbers, `op:numeric-multiply`;
    /// - of a duration and a number, in either order,
    ///   `op:multiply-dayTimeDuration` and `op:multiply-yearMonthDuration`.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for any other pair,
    /// and the errors of the [product of numbers](NumberRef::mul)
    /// or of the [product of a duration](Duration::mul).
    fn mul(self, other: Self) -> Self::Output {
        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => left * right,
            (ValueRef::Duration(duration), ValueRef::Number(factor))
            | (ValueRef::Number(factor), ValueRef::Duration(duration)) => {
                (duration * factor).map(DataValue::duration)
            }
            _ => Err(EvaluationError::TypeMismatch),
        }
    }
}

impl Div for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the quotient of two values:
    ///
    /// - of two numbers, `op:numeric-divide`;
    /// - of a duration and a number, `op:divide-dayTimeDuration` and its kin;
    /// - of two durations that share a kind, which is a decimal,
    ///   `op:divide-dayTimeDuration-by-dayTimeDuration` and its kin.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for any other pair,
    /// and the errors of the [quotient of numbers](NumberRef::div)
    /// or of the [quotient of durations](Duration::div).
    fn div(self, other: Self) -> Self::Output {
        match (self, other) {
            (ValueRef::Number(left), ValueRef::Number(right)) => left / right,
            (ValueRef::Duration(duration), ValueRef::Number(divisor)) => {
                (duration / divisor).map(DataValue::duration)
            }
            (ValueRef::Duration(left), ValueRef::Duration(right)) => left / right,
            _ => Err(EvaluationError::TypeMismatch),
        }
    }
}

impl Rem for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the remainder of the division of two integers, `op:numeric-mod`.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for a value that is not a number,
    /// and the errors of the [remainder of numbers](NumberRef::rem).
    fn rem(self, other: Self) -> Self::Output {
        let (left, right) = numbers(self, other)?;
        left % right
    }
}

impl Neg for ValueRef<'_> {
    type Output = Result<DataValue, EvaluationError>;

    /// Returns the negated number, `op:numeric-unary-minus`.
    ///
    /// # Errors
    ///
    /// Returns [TypeMismatch](EvaluationError::TypeMismatch) for a value that is not a number.
    fn neg(self) -> Self::Output {
        match self {
            ValueRef::Number(value) => Ok(-value),
            _ => Err(EvaluationError::TypeMismatch),
        }
    }
}

impl ValueRef<'_> {
    /// Returns the lexical form of the value as SPARQL's `STR` returns it,
    /// or `None` for a null, a tuple or a map, which have none.
    ///
    /// - A string and an IRI have their text, and a language string its text without the tag.
    /// - A double or a float has the text of XPath's cast to a string,
    ///   such as `5.5` or `1.0E100`.
    /// - Every other literal has its canonical lexical form.
    pub fn lexical_form(self) -> Option<String> {
        Some(match self {
            ValueRef::String(text) => text.to_owned(),
            ValueRef::LanguageString(value) => value.text().to_owned(),
            ValueRef::Iri(iri) => iri.to_string(),
            ValueRef::Boolean(value) => value.to_string(),
            ValueRef::Number(value) => value.to_string(),
            ValueRef::DateTime(value) => value.to_string(),
            ValueRef::Date(value) => value.to_string(),
            ValueRef::Time(value) => value.to_string(),
            ValueRef::Duration(value) => value.to_string(),
            ValueRef::Other(literal) => literal.lexical().to_owned(),
            ValueRef::Null(_) | ValueRef::Tuple(_) | ValueRef::Map(_) | ValueRef::Triple(_) => {
                return None;
            }
        })
    }
}

impl fmt::Display for ValueRef<'_> {
    /// Writes the value in term syntax.
    ///
    /// - An IRI is written without angle brackets if it [writes bare](IriRef::writes_bare),
    ///   and in angle brackets otherwise.
    /// - A string is quoted, with `\`, `"` and line breaks escaped.
    /// - A language-tagged string is quoted in the same way, followed by `@` and its tag.
    /// - A boolean is written `true` or `false`.
    /// - An integer or a decimal is written in its canonical lexical form, such as `42` or `1.5`.
    /// - A finite float or double is written with its suffix `f` or `d`.
    /// - An infinite float or double, a NaN, a dateTime, a date, a time, a duration,
    ///   and a literal of a datatype without native support are written as typed literals.
    /// - A null is written `_:` followed by its [number](Self::null_number).
    /// - A tuple or a map is written in its own syntax, recursively.
    ///
    /// Each value has one written form, and distinct values have distinct written forms.
    /// Every written form is read back as a term that denotes this value, except that of a null:
    /// `_:` followed by a number is read as a blank node, which does not identify this null.
    /// [bracketed](Self::bracketed) writes every IRI in angle brackets,
    /// and [term_parts](Self::term_parts) returns the parts of the written value.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_term(&mut TermText(f), IriForm::Bare)
    }
}

/// A value in term syntax with every IRI in angle brackets, as [ValueRef::bracketed] returns it.
#[derive(Debug, Clone, Copy)]
struct BracketedValue<'a>(ValueRef<'a>);

impl fmt::Display for BracketedValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.write_term(&mut TermText(f), IriForm::Bracketed)
    }
}

impl<'a> ValueRef<'a> {
    /// Returns the value in term syntax with every IRI in angle brackets,
    /// including the IRIs in tuples and maps and their labels.
    ///
    /// This form is read back as the same value even under a base IRI,
    /// which would make a bare name relative to the base.
    pub fn bracketed(self) -> impl fmt::Display + 'a {
        BracketedValue(self)
    }
}

impl ValueRef<'_> {
    /// Returns the parts of the value written in term syntax, in order,
    /// with its IRIs in the given form.
    ///
    /// The texts of the parts, one after the other, are the written value:
    /// what [Display](fmt::Display) writes for [IriForm::Bare],
    /// and what [bracketed](Self::bracketed) writes for [IriForm::Bracketed].
    ///
    /// # Example
    ///
    /// ```
    /// use nemo_physical::value::{DataValue, IriForm, TermPartRole, TupleValue, ValueDomain};
    ///
    /// let stop = DataValue::tuple(TupleValue::labeled(
    ///     "stop",
    ///     vec![DataValue::string("Hbf"), DataValue::integer(1)],
    /// ));
    /// let parts = stop.as_ref().term_parts(IriForm::Bare);
    ///
    /// let texts: Vec<&str> = parts.iter().map(|part| part.text.as_str()).collect();
    /// assert_eq!(texts, ["stop", "(", "\"Hbf\"", ", ", "1", ")"]);
    /// assert_eq!(parts[0].role, TermPartRole::Label);
    /// assert_eq!(parts[0].iri.as_deref(), Some("stop"));
    /// assert_eq!(parts[2].role, TermPartRole::Content);
    /// assert_eq!(parts[2].domain, ValueDomain::String);
    /// ```
    pub fn term_parts(self, iris: IriForm<'_>) -> Vec<TermPart> {
        let mut parts = CollectedParts::default();
        self.write_term(&mut parts, iris)
            .expect("collecting parts does not fail");

        parts.into_parts()
    }

    /// Hands the parts of the value in term syntax to a sink, with its IRIs in the given form.
    pub(super) fn write_term(self, sink: &mut impl TermSink, iris: IriForm<'_>) -> fmt::Result {
        const CONTENT: TermPartRole = TermPartRole::Content;

        match self {
            ValueRef::Iri(iri) => iris.write(sink, ValueDomain::Iri, CONTENT, iri),
            ValueRef::String(text) => sink.part(ValueDomain::String, CONTENT, Quoted(text), None),
            ValueRef::LanguageString(value) => value.write_term(sink),
            ValueRef::Boolean(value) => sink.part(ValueDomain::Boolean, CONTENT, value, None),
            ValueRef::Number(NumberRef::Float(value)) if value.is_finite() => {
                sink.part(ValueDomain::Float, CONTENT, format_args!("{value}f"), None)
            }
            ValueRef::Number(NumberRef::Float(value)) => self.write_typed(sink, iris, value),
            ValueRef::Number(NumberRef::Double(value)) if value.is_finite() => {
                sink.part(ValueDomain::Double, CONTENT, format_args!("{value}d"), None)
            }
            ValueRef::Number(NumberRef::Double(value)) => self.write_typed(sink, iris, value),
            ValueRef::Number(value) => sink.part(value.domain(), CONTENT, value, None),
            ValueRef::DateTime(value) => self.write_typed(sink, iris, value),
            ValueRef::Date(value) => self.write_typed(sink, iris, value),
            ValueRef::Time(value) => self.write_typed(sink, iris, value),
            ValueRef::Duration(value) => self.write_typed(sink, iris, value),
            ValueRef::Null(_) => sink.part(
                ValueDomain::Null,
                CONTENT,
                format_args!("_:{}", self.null_number().unwrap_or_default()),
                None,
            ),
            ValueRef::Tuple(tuple) => tuple.write_term(sink, iris),
            ValueRef::Map(map) => map.write_term(sink, iris),
            ValueRef::Other(literal) => literal.write_term(sink, iris),
            ValueRef::Triple(triple) => triple.write_term(sink, iris),
        }
    }

    /// Hands the value to a sink as a typed literal of the datatype of its domain.
    ///
    /// `lexical` displays the canonical lexical form of the value.
    fn write_typed(
        self,
        sink: &mut impl TermSink,
        iris: IriForm<'_>,
        lexical: impl fmt::Display,
    ) -> fmt::Result {
        let domain = self.domain();
        let datatype = domain
            .datatype_iri()
            .expect("a value written as a typed literal has a datatype");

        write_typed(sink, iris, domain, lexical, datatype)
    }
}

/// Hands a typed literal to a sink: its lexical form in quotes, `^^`, and its datatype.
///
/// `domain` is the domain of the literal,
/// and `lexical` displays its canonical lexical form, such as the value itself.
pub(super) fn write_typed(
    sink: &mut impl TermSink,
    iris: IriForm<'_>,
    domain: ValueDomain,
    lexical: impl fmt::Display,
    datatype: &str,
) -> fmt::Result {
    let content = Quoted(&lexical.to_string());

    sink.part(domain, TermPartRole::Content, content, None)?;
    sink.part(domain, TermPartRole::Punctuation, "^^", None)?;
    iris.write(sink, domain, TermPartRole::Datatype, IriRef::new(datatype))
}

/// Returns the result of `combine`, the sum or the difference, for two durations.
///
/// Fails with [TypeMismatch](EvaluationError::TypeMismatch) for durations that do not
/// [share a kind](Duration::shares_kind),
/// and with [Overflow](EvaluationError::Overflow) for a result beyond the value space.
fn durations(
    left: Duration,
    right: Duration,
    combine: fn(Duration, Duration) -> Option<Duration>,
) -> Result<DataValue, EvaluationError> {
    if !left.shares_kind(right) {
        return Err(EvaluationError::TypeMismatch);
    }
    combine(left, right)
        .map(DataValue::duration)
        .ok_or(EvaluationError::Overflow)
}

/// Returns a dateTime, date or time moved by a duration.
///
/// A time can only be moved by a dayTimeDuration.
/// Fails with [TypeMismatch](EvaluationError::TypeMismatch) for any other operand,
/// and with [Overflow](EvaluationError::Overflow) for a result beyond the value space.
fn shifted(point: ValueRef<'_>, duration: Duration) -> Result<DataValue, EvaluationError> {
    let shifted = match point {
        ValueRef::DateTime(value) => value.checked_add(duration).map(DataValue::datetime),
        ValueRef::Date(value) => value.checked_add(duration).map(DataValue::date),
        ValueRef::Time(value) if duration.is_day_time() => {
            value.checked_add(duration).map(DataValue::time)
        }
        _ => return Err(EvaluationError::TypeMismatch),
    };
    shifted.ok_or(EvaluationError::Overflow)
}

impl Ord for ValueRef<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (ValueRef::Iri(left), ValueRef::Iri(right)) => left.cmp(right),
            (ValueRef::String(left), ValueRef::String(right)) => left.cmp(right),
            (ValueRef::LanguageString(left), ValueRef::LanguageString(right)) => left.cmp(right),
            (ValueRef::Boolean(left), ValueRef::Boolean(right)) => left.cmp(right),
            (ValueRef::Number(left), ValueRef::Number(right)) => left.cmp(right),
            (ValueRef::DateTime(left), ValueRef::DateTime(right)) => left.cmp(right),
            (ValueRef::Date(left), ValueRef::Date(right)) => left.cmp(right),
            (ValueRef::Time(left), ValueRef::Time(right)) => left.cmp(right),
            (ValueRef::Duration(left), ValueRef::Duration(right)) => left.cmp(right),
            (ValueRef::Null(left), ValueRef::Null(right)) => left.cmp(right),
            (ValueRef::Tuple(left), ValueRef::Tuple(right)) => left.cmp(right),
            (ValueRef::Map(left), ValueRef::Map(right)) => left.cmp(right),
            (ValueRef::Other(left), ValueRef::Other(right)) => left.cmp(right),
            // Values of different domains are ordered by their domains.
            _ => self.domain().cmp(&other.domain()),
        }
    }
}

impl PartialOrd for ValueRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ValueRef<'_> {
    /// Returns whether two values are the same term, in agreement with [Ord].
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ValueRef::Iri(left), ValueRef::Iri(right)) => left == right,
            (ValueRef::String(left), ValueRef::String(right)) => left == right,
            (ValueRef::LanguageString(left), ValueRef::LanguageString(right)) => left == right,
            (ValueRef::Boolean(left), ValueRef::Boolean(right)) => left == right,
            (ValueRef::Number(left), ValueRef::Number(right)) => left == right,
            (ValueRef::DateTime(left), ValueRef::DateTime(right)) => left == right,
            (ValueRef::Date(left), ValueRef::Date(right)) => left == right,
            (ValueRef::Time(left), ValueRef::Time(right)) => left == right,
            (ValueRef::Duration(left), ValueRef::Duration(right)) => left == right,
            (ValueRef::Null(left), ValueRef::Null(right)) => left == right,
            (ValueRef::Tuple(left), ValueRef::Tuple(right)) => left == right,
            (ValueRef::Map(left), ValueRef::Map(right)) => left == right,
            (ValueRef::Other(left), ValueRef::Other(right)) => left == right,
            _ => false,
        }
    }
}

impl Eq for ValueRef<'_> {}

impl Hash for ValueRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.domain().hash(state);
        match self {
            ValueRef::Iri(iri) => iri.hash(state),
            ValueRef::String(string) => string.hash(state),
            ValueRef::LanguageString(value) => value.hash(state),
            ValueRef::Boolean(value) => value.hash(state),
            ValueRef::Number(value) => value.hash(state),
            ValueRef::DateTime(value) => value.hash(state),
            ValueRef::Date(value) => value.hash(state),
            ValueRef::Time(value) => value.hash(state),
            ValueRef::Duration(value) => value.hash(state),
            ValueRef::Null(id) => id.hash(state),
            ValueRef::Tuple(tuple) => tuple.hash(state),
            ValueRef::Map(map) => map.hash(state),
            ValueRef::Other(literal) => literal.hash(state),
            ValueRef::Triple(value) => value.hash(state),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        testing::number,
        value::{MapValue, TupleValue, datatype::xsd},
    };

    use EvaluationError::{DivisionByZero, Incomparable, Malformed, Overflow, TypeMismatch};

    /// Returns the value of a typed literal in the XSD namespace.
    ///
    /// Panics for a lexical form that the datatype does not accept.
    fn typed(datatype: &str, lexical: &str) -> DataValue {
        DataValue::typed_literal(&format!("{}{datatype}", xsd::NAMESPACE), lexical).expect(lexical)
    }

    /// Returns the dateTime with the given lexical form.
    fn datetime(lexical: &str) -> DataValue {
        typed("dateTime", lexical)
    }

    /// Returns the date with the given lexical form.
    fn date(lexical: &str) -> DataValue {
        typed("date", lexical)
    }

    /// Returns the time with the given lexical form.
    fn time(lexical: &str) -> DataValue {
        typed("time", lexical)
    }

    /// Returns the duration with the given lexical form.
    fn duration(lexical: &str) -> DataValue {
        typed("duration", lexical)
    }

    /// [bracketed](ValueRef::bracketed) writes every IRI in angle brackets,
    /// including labels and map keys, where `Display` writes bare names without them.
    #[test]
    fn bracketed_values_write_every_iri_in_brackets() {
        let map = MapValue::new([(DataValue::iri("k"), DataValue::iri("v"))]).expect("one key");
        let value = DataValue::tuple(TupleValue::labeled(
            "pt",
            vec![
                DataValue::iri("a"),
                DataValue::map(map),
                DataValue::integer(1),
            ],
        ));
        assert_eq!(value.to_string(), "pt(a, {k: v}, 1)");
        assert_eq!(
            value.as_ref().bracketed().to_string(),
            "<pt>(<a>, {<k>: <v>}, 1)"
        );
    }

    /// A label that is the name of a builtin is written in angle brackets,
    /// since the bare name would make a call, while the same name as a constant stays bare.
    /// A label named like a builtin in another case is written bare.
    #[test]
    fn a_label_that_names_a_builtin_is_written_in_brackets() {
        let tuple = DataValue::tuple(TupleValue::labeled("YEAR", vec![DataValue::iri("YEAR")]));
        assert_eq!(tuple.to_string(), "<YEAR>(YEAR)");
        let tuple = DataValue::tuple(TupleValue::labeled("isInteger", vec![]));
        assert_eq!(tuple.to_string(), "<isInteger>()");
        let tuple = DataValue::tuple(TupleValue::labeled("year", vec![DataValue::iri("year")]));
        assert_eq!(tuple.to_string(), "year(year)");

        let map = MapValue::labeled("STRLEN", [(DataValue::iri("a"), DataValue::integer(1))]);
        let map = DataValue::map(map.expect("one key"));
        assert_eq!(map.to_string(), "<STRLEN>{a: 1}");
    }

    /// Adding or subtracting a duration moves a dateTime, date or time as XPath's operators do.
    #[test]
    fn points_in_time_move_by_durations() {
        // The examples of the specification of XPath's operators.
        assert_eq!(
            &datetime("2000-10-30T11:12:00") + &duration("P1Y2M"),
            Ok(datetime("2001-12-30T11:12:00"))
        );
        assert_eq!(
            &datetime("2000-10-30T11:12:00") + &duration("P3DT1H15M"),
            Ok(datetime("2000-11-02T12:27:00"))
        );
        assert_eq!(
            &datetime("2000-10-30T11:12:00") - &duration("P1Y2M"),
            Ok(datetime("1999-08-30T11:12:00"))
        );
        assert_eq!(
            &datetime("2000-02-29T11:12:00") - &duration("P1Y"),
            Ok(datetime("1999-02-28T11:12:00"))
        );
        assert_eq!(
            &date("2000-10-30") + &duration("P1Y2M"),
            Ok(date("2001-12-30"))
        );
        assert_eq!(
            &date("2004-10-30Z") + &duration("P2DT2H30M0S"),
            Ok(date("2004-11-01Z"))
        );
        assert_eq!(
            &date("2000-10-30") - &duration("P3DT1H15M"),
            Ok(date("2000-10-26"))
        );
        assert_eq!(
            &time("11:12:00") + &duration("P3DT1H15M"),
            Ok(time("12:27:00"))
        );
        assert_eq!(
            &time("23:12:00+03:00") + &duration("P1DT3H15M"),
            Ok(time("02:27:00+03:00"))
        );
        assert_eq!(
            &time("08:20:00-05:00") - &duration("P23DT10H10M"),
            Ok(time("22:10:00-05:00"))
        );

        // Addition commutes, and a time cannot be moved by months.
        assert_eq!(
            &duration("P1Y2M") + &date("2000-10-30"),
            Ok(date("2001-12-30"))
        );
        assert_eq!(&time("11:12:00") + &duration("P1M"), Err(TypeMismatch));
        assert_eq!(&duration("P1M") - &date("2000-10-30"), Err(TypeMismatch));
    }

    /// The difference of two dateTimes, two dates or two times is the duration between them.
    #[test]
    fn points_in_time_are_durations_apart() {
        assert_eq!(
            &datetime("2000-10-30T06:12:00-05:00") - &datetime("1999-11-28T09:00:00Z"),
            Ok(duration("P337DT2H12M"))
        );
        assert_eq!(
            &date("2000-10-30") - &date("1999-11-28"),
            Ok(duration("P337D"))
        );
        assert_eq!(
            &date("2000-10-15-05:00") - &date("2000-10-10+02:00"),
            Ok(duration("P5DT7H"))
        );
        assert_eq!(
            &time("11:12:00Z") - &time("04:00:00-05:00"),
            Ok(duration("PT2H12M"))
        );
        assert_eq!(
            &time("17:00:00-06:00") - &time("08:00:00+09:00"),
            Ok(duration("P1D"))
        );
        assert_eq!(
            &time("24:00:00") - &time("23:59:59"),
            Ok(duration("-PT23H59M59S"))
        );

        // Without an implicit timezone offset,
        // a zoned and an unzoned value have no distance.
        assert_eq!(
            &date("2000-10-30Z") - &date("1999-11-28"),
            Err(Incomparable)
        );
        assert_eq!(
            &date("2000-10-30") - &datetime("1999-11-28T00:00:00"),
            Err(TypeMismatch)
        );
    }

    /// Durations of one kind are added, subtracted, multiplied and divided as XPath's operators
    /// do, and durations of different kinds are not combined.
    #[test]
    fn durations_combine_within_a_kind() {
        // The examples of XPath's operators.
        assert_eq!(
            &duration("P2Y11M") + &duration("P3Y3M"),
            Ok(duration("P6Y2M"))
        );
        assert_eq!(
            &duration("P2Y11M") - &duration("P3Y3M"),
            Ok(duration("-P4M"))
        );
        assert_eq!(
            &duration("P2DT12H5M") + &duration("P5DT12H"),
            Ok(duration("P8DT5M"))
        );
        assert_eq!(
            &duration("P2DT12H") - &duration("P1DT10H30M"),
            Ok(duration("P1DT1H30M"))
        );
        assert_eq!(&duration("P2Y11M") * &number("2.3"), Ok(duration("P6Y9M")));
        assert_eq!(&duration("P2Y11M") / &number("1.5"), Ok(duration("P1Y11M")));
        assert_eq!(&duration("P3Y4M") / &duration("-P1Y4M"), Ok(number("-2.5")));
        assert_eq!(
            &duration("PT2H10M") * &number("2.1"),
            Ok(duration("PT4H33M"))
        );
        assert_eq!(
            &duration("P1DT2H30M10.5S") / &number("1.5"),
            Ok(duration("PT17H40M7S"))
        );

        // The zero duration shares a kind with every duration, and is the result of a sum to zero.
        assert_eq!(&duration("P1M") - &duration("P1M"), Ok(duration("PT0S")));
        assert_eq!(&duration("PT0S") + &duration("P1M"), Ok(duration("P1M")));
        assert_eq!(&duration("P1M") + &duration("PT1S"), Err(TypeMismatch));
        assert_eq!(&duration("P1M") / &duration("PT1S"), Err(TypeMismatch));
        assert_eq!(&duration("PT1S") / &duration("PT0S"), Err(DivisionByZero));
    }

    /// Multiplying or dividing a duration by a number is exact and rounds halves up,
    /// and fails for a factor or divisor that leaves no finite duration.
    #[test]
    fn durations_scale_exactly_and_round_halves_up() {
        // A double is used as its shortest decimal form, 2.1, not as its exact binary value.
        assert_eq!(
            &DataValue::double(2.1) * &duration("PT2H10M"),
            Ok(duration("PT4H33M"))
        );
        assert_eq!(&duration("P1M") * &number("2.5"), Ok(duration("P3M")));
        assert_eq!(&duration("-P1M") * &number("2.5"), Ok(duration("-P2M")));
        assert_eq!(
            &duration("PT1S") / &number("3"),
            Ok(duration("PT0.333333333333333333S"))
        );

        assert_eq!(&duration("P1MT1S") * &number("2"), Err(TypeMismatch));
        assert_eq!(&duration("P1M") / &number("0"), Err(DivisionByZero));
        assert_eq!(
            &duration("P1M") / &DataValue::double(f64::INFINITY),
            Ok(duration("PT0S"))
        );
        assert_eq!(
            &duration("P1M") * &DataValue::double(f64::NAN),
            Err(Malformed)
        );
        assert_eq!(
            &duration("P1M") * &DataValue::double(f64::INFINITY),
            Err(Overflow)
        );
        assert_eq!(
            &duration("P1M") * &number("1000000000000000000000000000000"),
            Err(Overflow)
        );
    }

    /// Dates, times and durations are compared by value, as XPath's comparison operators do.
    #[test]
    fn dates_times_and_durations_compare_by_value() {
        // The examples of XPath's equality operators.
        assert_eq!(
            date("2004-12-25Z").value_eq(&date("2004-12-25+07:00")),
            Ok(false)
        );
        assert_eq!(
            date("2004-12-25-12:00").value_eq(&date("2004-12-26+12:00")),
            Ok(true)
        );
        assert_eq!(
            time("08:00:00+09:00").value_eq(&time("17:00:00-06:00")),
            Ok(false)
        );
        assert_eq!(
            time("21:30:00+10:30").value_eq(&time("06:00:00-05:00")),
            Ok(true)
        );
        assert_eq!(
            duration("P1Y").value_eq(&typed("yearMonthDuration", "P12M")),
            Ok(true)
        );
        assert_eq!(duration("P1Y").value_eq(&duration("P365D")), Ok(false));

        assert_eq!(
            date("2004-12-24Z").value_cmp(&date("2004-12-25Z")),
            Ok(Some(Ordering::Less))
        );
        assert_eq!(
            duration("P1Y").value_cmp(&duration("P11M")),
            Ok(Some(Ordering::Greater))
        );
        assert_eq!(
            duration("PT0S").value_cmp(&duration("P1M")),
            Ok(Some(Ordering::Less))
        );
        assert_eq!(
            duration("P1M").value_cmp(&duration("PT1S")),
            Err(Incomparable)
        );
    }

    /// The arithmetic operators compute on numbers, and fail with the error that names the cause.
    #[test]
    fn arithmetic_names_its_errors() {
        let int = DataValue::integer;
        assert_eq!(&int(1) + &int(2), Ok(int(3)));
        assert_eq!(&int(7) - &number("0.5"), Ok(number("6.5")));
        assert_eq!(&int(6) * &int(7), Ok(int(42)));
        assert_eq!(&int(7) / &int(2), Ok(number("3.5")));
        assert_eq!(&int(-7) % &int(3), Ok(int(-1)));
        assert_eq!(-&int(7), Ok(int(-7)));

        assert_eq!(&int(1) + &DataValue::string("1"), Err(TypeMismatch));
        assert_eq!(-&DataValue::boolean(true), Err(TypeMismatch));
        assert_eq!(&int(1) / &int(0), Err(DivisionByZero));
        assert_eq!(&int(1) % &int(0), Err(DivisionByZero));
        assert_eq!(&number("1.5") % &int(1), Err(TypeMismatch));
        assert_eq!(&int(3) * &int(i64::MAX), Ok(number("27670116110564327421")));
    }

    /// Floating-point arithmetic results in infinities and NaN instead of failing.
    #[test]
    fn floating_arithmetic_stays_in_its_value_space() {
        // A zero divisor and an overflow give values, as XPath's `op:numeric-*` define them.
        assert_eq!(
            &DataValue::double(1.0) / &DataValue::float(0.0),
            Ok(DataValue::double(f64::INFINITY))
        );
        assert_eq!(
            &DataValue::double(1e300) * &DataValue::double(1e300),
            Ok(DataValue::double(f64::INFINITY))
        );
        assert_eq!(
            -&DataValue::double(f64::INFINITY),
            Ok(DataValue::double(f64::NEG_INFINITY))
        );
        assert_eq!(
            &DataValue::float(0.0) / &DataValue::integer(0),
            Ok(DataValue::float(f32::NAN))
        );
    }

    /// Value equality compares numbers and dateTimes by value,
    /// finds values of different domains unequal,
    /// and cannot compare a literal of a datatype without native support with another literal.
    #[test]
    fn equality_follows_same_value() {
        let int = DataValue::integer;
        let datetime =
            |lexical| DataValue::datetime(DateTime::from_lexical(lexical).expect("well-formed"));

        assert_eq!(int(1).value_eq(&number("1.0")), Ok(true));
        assert_eq!(int(1).value_eq(&DataValue::double(1.0)), Ok(true));
        assert_eq!(
            datetime("2000-01-01T12:00:00Z").value_eq(&datetime("2000-01-01T13:00:00+01:00")),
            Ok(true)
        );
        assert_eq!(
            DataValue::string("a").value_eq(&DataValue::string("b")),
            Ok(false)
        );
        assert_eq!(DataValue::iri("a").value_eq(&int(1)), Ok(false));

        // Values of different domains with native support are different values.
        assert_eq!(DataValue::string("1").value_eq(&int(1)), Ok(false));
        assert_eq!(DataValue::boolean(true).value_eq(&int(1)), Ok(false));
        let tagged = DataValue::language_string("a", "en").expect("a well-formed tag");
        assert_eq!(DataValue::string("a").value_eq(&tagged), Ok(false));

        // A literal of a datatype without native support equals the same term.
        // Whether it has the value of another literal cannot be told.
        let other = |lexical| DataValue::other("http://example.org/t", lexical).expect("other");
        assert_eq!(other("a").value_eq(&other("a")), Ok(true));
        assert_eq!(other("a").value_eq(&other("b")), Err(Incomparable));
        assert_eq!(other("1").value_eq(&int(1)), Err(Incomparable));
        assert_eq!(int(1).value_eq(&other("1")), Err(Incomparable));
        assert_eq!(other("a").value_eq(&DataValue::iri("a")), Ok(false));
    }

    /// Tuples and maps with the same label and length are compared by value element by element,
    /// and a pair of elements that is not equal decides.
    #[test]
    fn structures_are_equal_by_value_element_by_element() {
        let int = DataValue::integer;
        let one = DataValue::double(1.0);
        let tuple = |elements: Vec<DataValue>| DataValue::tuple(TupleValue::new(elements));
        let map = |key: &str, value: DataValue| {
            DataValue::map(MapValue::new([(DataValue::iri(key), value)]).expect("one key"))
        };

        let pair = tuple(vec![int(1), int(2)]);
        assert_eq!(pair.value_eq(&tuple(vec![one.clone(), int(2)])), Ok(true));
        assert_eq!(
            pair.value_eq(&tuple(vec![int(1), int(2), int(3)])),
            Ok(false)
        );
        let labeled = DataValue::tuple(TupleValue::labeled("p", vec![int(1), int(2)]));
        assert_eq!(pair.value_eq(&labeled), Ok(false));

        // Elements of different domains are unequal, and so are a structure and a scalar.
        let mixed = tuple(vec![int(1), DataValue::string("a")]);
        assert_eq!(mixed.value_eq(&pair), Ok(false));
        assert_eq!(pair.value_eq(&int(1)), Ok(false));
        assert_eq!(pair.value_eq(&map("k", int(1))), Ok(false));

        // A pair of elements that cannot be compared is an error,
        // unless a pair is unequal, before it or after it.
        let other = |lexical| DataValue::other("http://example.org/t", lexical).expect("other");
        let undecided = tuple(vec![other("a"), int(2)]);
        assert_eq!(
            undecided.value_eq(&tuple(vec![other("b"), int(2)])),
            Err(Incomparable)
        );
        assert_eq!(
            undecided.value_eq(&tuple(vec![other("b"), int(3)])),
            Ok(false)
        );
        assert_eq!(
            tuple(vec![int(2), other("a")]).value_eq(&tuple(vec![int(3), other("b")])),
            Ok(false)
        );

        // Keys are compared as terms, and values by value.
        assert_eq!(map("k", int(1)).value_eq(&map("k", one)), Ok(true));
        assert_eq!(map("k", int(1)).value_eq(&map("j", int(1))), Ok(false));
        assert_eq!(
            map("k", other("a")).value_eq(&map("k", other("b"))),
            Err(Incomparable)
        );
    }

    /// Values are ordered by value within numbers, strings and booleans,
    /// a NaN leaves the order undefined, and unrelated domains cannot be compared.
    #[test]
    fn order_is_defined_within_domains() {
        let int = DataValue::integer;
        assert_eq!(int(1).value_cmp(&number("1.5")), Ok(Some(Ordering::Less)));
        assert_eq!(
            DataValue::string("b").value_cmp(&DataValue::string("a")),
            Ok(Some(Ordering::Greater))
        );
        assert_eq!(
            DataValue::boolean(false).value_cmp(&DataValue::boolean(true)),
            Ok(Some(Ordering::Less))
        );
        assert_eq!(DataValue::double(f64::NAN).value_cmp(&int(1)), Ok(None));
        assert_eq!(int(1).value_cmp(&DataValue::string("1")), Err(Incomparable));
    }

    /// A literal has the IRI of its datatype, and an IRI has no datatype.
    #[test]
    fn values_name_their_datatype() {
        assert_eq!(
            ValueRef::Number(NumberRef::Decimal(42.into())).datatype_iri(),
            Some("http://www.w3.org/2001/XMLSchema#integer")
        );
        assert_eq!(
            ValueRef::Iri(IriRef::new("http://example.org")).datatype_iri(),
            None
        );

        let literal = OtherLiteralRef::new("http://example.org/unit", "5cm").expect("not native");
        assert_eq!(
            ValueRef::Other(literal).datatype_iri(),
            Some("http://example.org/unit")
        );
    }
}
