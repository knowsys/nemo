//! Writing types in the type syntax of Nemo declarations.
//!
//! [TypeSyntax] writes a database [Type] the way a `@declare` writes a column's type.

use std::fmt::{self, Display, Formatter};

use nemo_physical::value::{
    DomainSet, LabelBound, MapShape, Reference, ReferencedTypes, TupleShape, Type, TypeName,
    ValueDomain, ValueRef,
};

use crate::model::BaseType;

/// A [Type], displayed in the type syntax of Nemo declarations.
///
/// The display is for reading.
/// It does not always parse back as a declaration: `other literal`, `no value`, the keys of
/// a map shape and the equations of a type that contains itself have no declaration syntax.
///
/// - A type is written as its domains, separated by `|`.
/// - A tuple or map domain with known shapes is written as those shapes,
///   in place of the word `tuple` or `map`.
/// - Values with a type name are written as that type name.
/// - All four numeric domains together are written as `number`.
/// - Integers are a subset of the decimals,
///   so the integer and the decimal domain together are written as `decimal`.
/// - All three duration domains together are written as `duration`.
/// - The type of every value is written as `any`, and the empty type as `no value`.
/// - A type that contains itself is written with a letter for each such type,
///   and an equation for each letter: `T where T = nil() | cons(int, T)`.
///   Only a display [within](Self::within) what the type refers to has the equations.
#[derive(Debug, Clone, Copy)]
pub struct TypeSyntax<'a> {
    /// The type.
    datatype: &'a Type,
    /// What the type refers to, if it is known.
    types: Option<&'a ReferencedTypes>,
}

impl<'a> TypeSyntax<'a> {
    /// Returns the display of the given type in declaration syntax.
    pub fn of(datatype: &'a Type) -> Self {
        Self {
            datatype,
            types: None,
        }
    }

    /// Returns the display of the given type in declaration syntax,
    /// with an equation for each type that it refers to in `types`.
    pub fn within(datatype: &'a Type, types: &'a ReferencedTypes) -> Self {
        Self {
            datatype,
            types: Some(types),
        }
    }
}

impl Display for TypeSyntax<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut writer = Writer {
            types: self.types,
            letters: Vec::new(),
            contained: Vec::new(),
        };
        writer.write(f, self.datatype)?;

        // Writing an equation can add letters, whose equations follow.
        let mut written = 0;
        while let Some(lettered) = writer.letters.get(written).cloned() {
            let joint = if written == 0 { "where" } else { "and" };
            write!(f, " {joint} {} = ", Letter(written))?;
            writer.write_out(f, &lettered)?;
            written += 1;
        }

        Ok(())
    }
}

/// The letter of the equation at an index: `T` to `Z`, then `T1` to `Z1`, and so on.
struct Letter(usize);

impl Display for Letter {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        const LETTERS: [char; 7] = ['T', 'U', 'V', 'W', 'X', 'Y', 'Z'];
        write!(f, "{}", LETTERS[self.0 % LETTERS.len()])?;
        match self.0 / LETTERS.len() {
            0 => Ok(()),
            round => write!(f, "{round}"),
        }
    }
}

/// Writes one type and its equations.
struct Writer<'a> {
    /// What the type refers to, if it is known.
    types: Option<&'a ReferencedTypes>,
    /// The types that the written text gives a letter, in the order of their letters.
    ///
    /// Each is as [read](Writer::read) returns it.
    letters: Vec<Type>,
    /// For the types that were asked about, whether they contain themselves.
    contained: Vec<(Type, bool)>,
}

impl Writer<'_> {
    /// Writes a type.
    ///
    /// A type that contains itself, in a component at any level of what its references
    /// stand for, is written as a letter, whose equation follows the type.
    /// Any other type is written out.
    fn write(&mut self, f: &mut Formatter<'_>, datatype: &Type) -> fmt::Result {
        let datatype = self.read(datatype);
        if self.contains_itself(&datatype) {
            return write!(f, "{}", self.letter(&datatype));
        }

        self.write_out(f, &datatype)
    }

    /// Returns a type without the parts that have no value.
    fn read(&self, datatype: &Type) -> Type {
        match self.types {
            Some(types) => datatype.without_valueless(types),
            None => datatype.clone(),
        }
    }

    /// Writes a type out: its domains, its shapes, and the shapes of what its references
    /// stand for. Only a type name is written as the name.
    fn write_out(&mut self, f: &mut Formatter<'_>, datatype: &Type) -> fmt::Result {
        let (written, named, unknown) = self.standing(datatype);
        let datatype = &written;

        let mut first = true;
        let mut separate = |f: &mut Formatter<'_>| -> fmt::Result {
            if !first {
                f.write_str(" | ")?;
            }
            first = false;
            Ok(())
        };

        // A reference that is not known may stand for any value.
        if unknown {
            return f.write_str(BaseType::Any.name());
        }

        // The values with a type name are written as the type name alone.
        let mut named_domains = DomainSet::EMPTY;
        let mut names: Vec<&TypeName> = Vec::new();
        for (domain, of_domain) in datatype.type_names() {
            named_domains = named_domains.with(domain);
            for name in of_domain {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        for name in names.iter().copied().chain(&named) {
            separate(f)?;
            f.write_str(name.as_str())?;
        }

        let mut domains = datatype.domains();
        for domain in ValueDomain::ALL {
            if named_domains.contains(domain) {
                domains = domains.without(domain);
            }
        }
        // Without shapes, the structured domains are written with the others,
        // so that every domain together is written as `any`.
        let shaped = datatype.tuple_shapes().is_some() || datatype.map_shapes().is_some();
        let plain = if shaped {
            domains
                .without(ValueDomain::Tuple)
                .without(ValueDomain::Map)
        } else {
            domains
        };
        if !plain.is_empty() {
            separate(f)?;
            fmt_domains(f, plain)?;
        }
        if shaped && domains.contains(ValueDomain::Tuple) {
            match datatype.tuple_shapes() {
                Some(shapes) => {
                    for shape in shapes {
                        separate(f)?;
                        self.write_tuple(f, shape)?;
                    }
                }
                None => {
                    separate(f)?;
                    f.write_str(BaseType::Tuple.name())?;
                }
            }
        }
        if shaped && domains.contains(ValueDomain::Map) {
            match datatype.map_shapes() {
                Some(shapes) => {
                    for shape in shapes {
                        separate(f)?;
                        self.write_map(f, shape)?;
                    }
                }
                None => {
                    separate(f)?;
                    f.write_str(BaseType::Map.name())?;
                }
            }
        }

        if first {
            f.write_str("no value")?;
        }

        Ok(())
    }

    /// Returns what a type stands for one level down: its own domains and shapes with those
    /// of what its references stand for, the type names that it refers to,
    /// and whether it refers to something that is not known.
    ///
    /// A type name that the other parts already cover is left out.
    fn standing(&self, datatype: &Type) -> (Type, Vec<TypeName>, bool) {
        let mut written = datatype.without_references();
        let mut named: Vec<TypeName> = Vec::new();
        let mut unknown = false;
        for reference in datatype.references() {
            match (reference, self.types) {
                (Reference::Named(name), _) => named.push(name.clone()),
                (other, Some(types)) => match types.referenced(other) {
                    Some(standing) => {
                        let read = standing.without_valueless(types);
                        let (inner, inner_named, inner_unknown) = self.standing(&read);

                        // The tuples and maps under a type name are written as the name,
                        // apart from those of the other references.
                        let mut plain = DomainSet::ANY;
                        for (domain, names) in inner.type_names() {
                            if DomainSet::STRUCTURED.contains(domain) {
                                plain = plain.without(domain);
                                named.extend(names.iter().cloned());
                            }
                        }
                        written = written.union(&inner.intersect(&Type::of_domains(plain)));
                        named.extend(inner_named);
                        unknown |= inner_unknown;
                    }
                    None => unknown = true,
                },
                (_, None) => unknown = true,
            }
        }
        named.sort();
        named.dedup();

        (written, named, unknown)
    }

    /// Returns the letter of a type, a new one if the type has none yet.
    fn letter(&mut self, datatype: &Type) -> Letter {
        let index = match self.letters.iter().position(|known| known == datatype) {
            Some(index) => index,
            None => {
                self.letters.push(datatype.clone());
                self.letters.len() - 1
            }
        };

        Letter(index)
    }

    /// Returns whether a type contains itself: whether a component, at any level,
    /// of the shapes that the type stands for is the type again.
    fn contains_itself(&mut self, datatype: &Type) -> bool {
        if datatype.references().is_empty() {
            return false;
        }
        if let Some((_, contained)) = self.contained.iter().find(|(known, _)| known == datatype) {
            return *contained;
        }

        let mut reached: Vec<Type> = Vec::new();
        let mut pending: Vec<Type> = vec![datatype.clone()];
        let mut contained = false;
        while let Some(reading) = pending.pop() {
            let (written, _, _) = self.standing(&reading);
            for component in components(&written) {
                let component = self.read(component);
                if component == *datatype {
                    contained = true;
                    pending.clear();
                    break;
                }
                if !component.references().is_empty() && !reached.contains(&component) {
                    reached.push(component.clone());
                    pending.push(component);
                }
            }
        }
        self.contained.push((datatype.clone(), contained));

        contained
    }

    /// Writes a tuple shape as `label(t1, t2)`.
    ///
    /// A single element is written in parentheses alone, as in `(int)`,
    /// since a type in parentheses is a tuple type in a declaration.
    fn write_tuple(&mut self, f: &mut Formatter<'_>, shape: &TupleShape) -> fmt::Result {
        fmt_label(f, &shape.label)?;
        f.write_str("(")?;
        for (index, element) in shape.elements.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }

            self.write(f, element)?;
        }

        f.write_str(")")
    }

    /// Writes a map shape as `label{key: t, ...}`.
    ///
    /// Keys are written briefly, to be read in messages rather than parsed back:
    /// - an IRI without angle brackets,
    /// - a string in quotes,
    /// - an integer as a number,
    /// - any other key as its domain.
    fn write_map(&mut self, f: &mut Formatter<'_>, shape: &MapShape) -> fmt::Result {
        fmt_label(f, &shape.label)?;
        f.write_str("{")?;
        for (index, (key, value)) in shape.pairs().iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }

            match key.as_ref() {
                ValueRef::Iri(iri) => write!(f, "{iri}")?,
                ValueRef::String(text) => write!(f, "{text:?}")?,
                ValueRef::Number(number) if number.is_integral() => write!(f, "{number}")?,
                other => fmt_domains(f, DomainSet::of(other.domain()))?,
            }

            f.write_str(": ")?;
            self.write(f, value)?;
        }

        f.write_str("}")
    }
}

/// Returns the types of the components of the shapes of a type.
fn components(datatype: &Type) -> impl Iterator<Item = &Type> {
    let elements = datatype
        .tuple_shapes()
        .into_iter()
        .flatten()
        .flat_map(|shape| shape.elements.iter());
    let values = datatype
        .map_shapes()
        .into_iter()
        .flatten()
        .flat_map(|shape| shape.pairs().iter().map(|(_, value)| value));
    elements.chain(values)
}

/// Returns the word that a domain is written as.
///
/// A domain that can be declared is written as its keyword in declarations.
/// The domain of literals of other datatypes has no keyword, and is written as `other literal`.
fn keyword(domain: ValueDomain) -> &'static str {
    match domain {
        ValueDomain::Iri => BaseType::Iri.name(),
        ValueDomain::String => BaseType::String.name(),
        ValueDomain::LanguageString => BaseType::LanguageString.name(),
        ValueDomain::Boolean => BaseType::Bool.name(),
        ValueDomain::Integer => BaseType::Int.name(),
        ValueDomain::Decimal => BaseType::Decimal.name(),
        ValueDomain::Float => BaseType::Float.name(),
        ValueDomain::Double => BaseType::Double.name(),
        ValueDomain::DateTime => BaseType::DateTime.name(),
        ValueDomain::Date => BaseType::Date.name(),
        ValueDomain::Time => BaseType::Time.name(),
        ValueDomain::DayTimeDuration => BaseType::DayTimeDuration.name(),
        ValueDomain::YearMonthDuration => BaseType::YearMonthDuration.name(),
        ValueDomain::Duration => BaseType::Duration.name(),
        ValueDomain::Tuple => BaseType::Tuple.name(),
        ValueDomain::Map => BaseType::Map.name(),
        ValueDomain::Null => BaseType::Null.name(),
        ValueDomain::Other => "other literal",
    }
}

/// Writes a domain set by its keywords, separated by `|`.
///
/// The domains are combined into `number`, `decimal` and `duration`
/// as the doc of [TypeSyntax] lists.
fn fmt_domains(f: &mut Formatter<'_>, domains: DomainSet) -> fmt::Result {
    if domains.is_empty() {
        return f.write_str("no value");
    }
    if domains == DomainSet::ANY {
        return f.write_str(BaseType::Any.name());
    }

    let full_number = DomainSet::NUMERIC.is_subset(domains);
    let full_decimal = DomainSet::EXACT.is_subset(domains);
    let full_duration = DomainSet::DURATION.is_subset(domains);
    let folded = |domain| match domain {
        ValueDomain::Float | ValueDomain::Double => full_number,
        ValueDomain::Decimal => full_decimal,
        ValueDomain::YearMonthDuration | ValueDomain::Duration => full_duration,
        _ => false,
    };
    let mut first = true;
    for domain in ValueDomain::ALL {
        if !domains.contains(domain) || folded(domain) {
            continue;
        }
        if !first {
            f.write_str(" | ")?;
        }

        first = false;
        f.write_str(match domain {
            ValueDomain::Integer if full_number => BaseType::Number.name(),
            ValueDomain::Integer if full_decimal => BaseType::Decimal.name(),
            ValueDomain::DayTimeDuration if full_duration => BaseType::Duration.name(),
            other => keyword(other),
        })?;
    }

    Ok(())
}

/// Writes the label of a tuple or map shape, if the shape has exactly one known label.
///
/// An unknown label and the absence of a label both write nothing.
fn fmt_label(f: &mut Formatter<'_>, label: &LabelBound) -> fmt::Result {
    if let LabelBound::Exactly(Some(label)) = label {
        f.write_str(label)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use nemo_physical::value::{DataValue, TupleValue};

    use crate::model::Program;

    /// Returns the type syntax of a set of domains.
    fn render(domains: DomainSet) -> String {
        TypeSyntax::of(&Type::of_domains(domains)).to_string()
    }

    /// Each domain is written as its keyword,
    /// and the empty and the full domain set are written as `no value` and `any`.
    #[test]
    fn domains_read_by_their_keywords() {
        assert_eq!(render(DomainSet::EMPTY), "no value");
        assert_eq!(render(DomainSet::ANY), "any");
        assert_eq!(
            render(DomainSet::INTEGER.with(ValueDomain::String)),
            "string | int"
        );
        assert_eq!(render(DomainSet::of(ValueDomain::Null)), "null");
    }

    /// The integer and the decimal domain together are written as `decimal`.
    #[test]
    fn the_decimal_halves_read_folded() {
        // A type with both the integer and the decimal domain is written as `decimal`.
        assert_eq!(render(DomainSet::EXACT), "decimal");
        assert_eq!(
            render(
                DomainSet::STRING
                    .with(ValueDomain::Integer)
                    .with(ValueDomain::Decimal)
            ),
            "string | decimal"
        );

        // Either domain alone is written as its own keyword.
        assert_eq!(render(DomainSet::INTEGER), "int");
        assert_eq!(render(DomainSet::DECIMAL), "decimal");
    }

    /// The three duration domains together are written as `duration`,
    /// and one of them alone is written as its own keyword.
    #[test]
    fn the_duration_domains_read_folded() {
        assert_eq!(render(DomainSet::DURATION), "duration");
        assert_eq!(
            render(DomainSet::DURATION.with(ValueDomain::Date)),
            "date | duration"
        );
        assert_eq!(render(DomainSet::DAY_TIME_DURATION), "daytimeduration");
    }

    /// The four numeric domains together are written as `number`.
    #[test]
    fn the_numeric_domains_read_folded() {
        assert_eq!(render(DomainSet::NUMERIC), "number");
        assert_eq!(
            render(DomainSet::NUMERIC.with(ValueDomain::String)),
            "string | number"
        );

        // Without all four numeric domains, the integer and the decimal domain still combine.
        assert_eq!(
            render(DomainSet::EXACT.with(ValueDomain::Double)),
            "decimal | double"
        );
    }

    /// A tuple shape is written as in a declaration, which reads a single element in
    /// parentheses as a tuple, and a map domain without known shapes is written as `map`.
    #[test]
    fn shapes_read_as_declarations() {
        let point = DataValue::tuple(TupleValue::labeled(
            "point",
            vec![DataValue::integer(1), DataValue::string("x")],
        ));
        let typed = Type::of_value(point.as_ref());
        assert_eq!(TypeSyntax::of(&typed).to_string(), "point(int, string)");

        let single =
            Type::of_value(DataValue::tuple(TupleValue::new([DataValue::integer(1)])).as_ref());
        let written = TypeSyntax::of(&single).to_string();
        assert_eq!(written, "(int)");
        let (_, diagnostics) = Program::parse(&format!("@declare p({written}) ."));
        assert!(diagnostics.is_empty(), "{diagnostics:?}");

        let mixed = Type::of(ValueDomain::String).union(&typed);
        assert_eq!(
            TypeSyntax::of(&mixed).to_string(),
            "string | point(int, string)"
        );
        assert_eq!(
            TypeSyntax::of(&Type::of(ValueDomain::Map)).to_string(),
            "map"
        );
    }
}
