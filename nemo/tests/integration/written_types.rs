//! The values of a written type: `isType` holds, and `@declare` admits a fact, for exactly
//! the values that the type contains.
//!
//! The tests generate type definitions, types and values, and compare what the engine does
//! with [WrittenType::contains], which reads a type as the set of its values.

use std::fmt::{self, Display, Formatter};

use nemo::codes;
use nemo_physical::diagnostics::Severity;

use crate::common::{check, count, rows, run};

/// The labels of the generated tuples and maps.
const LABELS: [&str; 2] = ["a", "b"];

/// The keys of the generated maps.
const KEYS: [&str; 2] = ["k", "l"];

/// The number of generated programs of one test.
const PROGRAMS: u64 = 200;

/// A kind of value without components.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scalar {
    /// An integer.
    Integer,
    /// A decimal that is no integer.
    Decimal,
    /// A double.
    Double,
    /// A float.
    Float,
    /// A plain string.
    String,
    /// A language-tagged string.
    LanguageString,
    /// An IRI.
    Iri,
    /// A boolean.
    Boolean,
    /// A date.
    Date,
}

impl Scalar {
    /// Every kind.
    const ALL: [Self; 9] = [
        Scalar::Integer,
        Scalar::Decimal,
        Scalar::Double,
        Scalar::Float,
        Scalar::String,
        Scalar::LanguageString,
        Scalar::Iri,
        Scalar::Boolean,
        Scalar::Date,
    ];

    /// Returns a constant of the kind, as a program writes it.
    fn constant(self) -> &'static str {
        match self {
            Scalar::Integer => "7",
            Scalar::Decimal => "2.5",
            Scalar::Double => "1.5E0",
            Scalar::Float => "\"1.5\"^^<http://www.w3.org/2001/XMLSchema#float>",
            Scalar::String => "\"s\"",
            Scalar::LanguageString => "\"s\"@en",
            Scalar::Iri => "item",
            Scalar::Boolean => "true",
            Scalar::Date => "\"2020-01-01\"^^<http://www.w3.org/2001/XMLSchema#date>",
        }
    }
}

/// A key of a map or of a map type, with what belongs to it.
#[derive(Debug, Clone, PartialEq)]
struct Keyed<T> {
    /// The key.
    key: &'static str,
    /// The value of a map, or the type of a map type's field.
    held: T,
}

/// A value of a generated program.
#[derive(Debug, Clone, PartialEq)]
enum Value {
    /// A value without components.
    Scalar(Scalar),
    /// A tuple.
    Tuple {
        /// The label, if the tuple has one.
        label: Option<&'static str>,
        /// The elements.
        elements: Vec<Value>,
    },
    /// A map, which has each key once.
    Map {
        /// The label, if the map has one.
        label: Option<&'static str>,
        /// The pairs.
        pairs: Vec<Keyed<Value>>,
    },
}

impl Display for Value {
    /// Writes the value as a program writes it.
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Value::Scalar(scalar) => f.write_str(scalar.constant()),
            Value::Tuple { label, elements } => {
                write!(f, "{}(", label.unwrap_or(""))?;
                write_list(f, elements)?;

                // Parentheses around one term group it, and the comma makes it a tuple.
                if label.is_none() && elements.len() == 1 {
                    f.write_str(",")?;
                }

                f.write_str(")")
            }
            Value::Map { label, pairs } => {
                write!(f, "{}{{", label.unwrap_or(""))?;
                write_list(f, pairs)?;
                f.write_str("}")
            }
        }
    }
}

impl<T> Display for Keyed<T>
where
    T: Display,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.key, self.held)
    }
}

/// Writes the items with a comma between them.
fn write_list<T>(f: &mut Formatter<'_>, items: &[T]) -> fmt::Result
where
    T: Display,
{
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }

    Ok(())
}

/// A base type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Base {
    /// Every value.
    Any,
    /// The plain strings.
    String,
    /// The language-tagged strings.
    LanguageString,
    /// The IRIs.
    Iri,
    /// The integers.
    Int,
    /// The doubles.
    Double,
    /// The floats.
    Float,
    /// The decimals, integers included.
    Decimal,
    /// The integers, decimals, floats and doubles.
    Number,
    /// The booleans.
    Bool,
    /// The dates.
    Date,
    /// The nulls, which no program writes.
    Null,
    /// Every tuple.
    Tuple,
    /// Every map.
    Map,
}

impl Base {
    /// Every base type that the tests generate.
    const ALL: [Self; 14] = [
        Base::Any,
        Base::String,
        Base::LanguageString,
        Base::Iri,
        Base::Int,
        Base::Double,
        Base::Float,
        Base::Decimal,
        Base::Number,
        Base::Bool,
        Base::Date,
        Base::Null,
        Base::Tuple,
        Base::Map,
    ];

    /// Returns the name of the type in a program.
    fn name(self) -> &'static str {
        match self {
            Base::Any => "any",
            Base::String => "string",
            Base::LanguageString => "langstring",
            Base::Iri => "iri",
            Base::Int => "int",
            Base::Double => "double",
            Base::Float => "float",
            Base::Decimal => "decimal",
            Base::Number => "number",
            Base::Bool => "bool",
            Base::Date => "date",
            Base::Null => "null",
            Base::Tuple => "tuple",
            Base::Map => "map",
        }
    }

    /// Returns the kinds of the values without components that the type contains.
    fn scalars(self) -> &'static [Scalar] {
        match self {
            Base::Any => &Scalar::ALL,
            Base::String => &[Scalar::String],
            Base::LanguageString => &[Scalar::LanguageString],
            Base::Iri => &[Scalar::Iri],
            Base::Int => &[Scalar::Integer],
            Base::Double => &[Scalar::Double],
            Base::Float => &[Scalar::Float],
            Base::Decimal => &[Scalar::Integer, Scalar::Decimal],
            Base::Number => &[
                Scalar::Integer,
                Scalar::Decimal,
                Scalar::Double,
                Scalar::Float,
            ],
            Base::Bool => &[Scalar::Boolean],
            Base::Date => &[Scalar::Date],
            Base::Null | Base::Tuple | Base::Map => &[],
        }
    }

    /// Returns whether the value is one of the type.
    fn contains(self, value: &Value) -> bool {
        match value {
            Value::Scalar(scalar) => self.scalars().contains(scalar),
            Value::Tuple { .. } => matches!(self, Base::Any | Base::Tuple),
            Value::Map { .. } => matches!(self, Base::Any | Base::Map),
        }
    }
}

/// What a tuple or map type says about the label of its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LabelRule {
    /// The values have no label, as in `(int, int)`.
    Unlabeled,
    /// The values have any label or none, as in `_(int, int)`.
    Any,
    /// The values have this label, as in `a(int, int)`.
    Exactly(&'static str),
}

impl LabelRule {
    /// Returns whether a value with the given label follows the rule.
    fn allows(self, label: Option<&str>) -> bool {
        match self {
            LabelRule::Unlabeled => label.is_none(),
            LabelRule::Any => true,
            LabelRule::Exactly(exact) => label == Some(exact),
        }
    }

    /// Returns what a type with this rule is written with before its fields.
    fn prefix(self) -> &'static str {
        match self {
            LabelRule::Unlabeled => "",
            LabelRule::Any => "_",
            LabelRule::Exactly(label) => label,
        }
    }
}

/// A type as a program writes it.
#[derive(Debug, Clone, PartialEq)]
enum WrittenType {
    /// A base type.
    Base(Base),
    /// The type name of the definition with this index.
    Named(usize),
    /// A tuple type.
    Tuple {
        /// The rule for the label.
        label: LabelRule,
        /// The types of the elements.
        fields: Vec<WrittenType>,
    },
    /// A map type, which has each key once.
    Map {
        /// The rule for the label.
        label: LabelRule,
        /// The types of the values, by key.
        fields: Vec<Keyed<WrittenType>>,
    },
    /// A union of types, of which none is a union.
    Union(Vec<WrittenType>),
}

impl WrittenType {
    /// Returns whether the value is one of the type.
    ///
    /// `definitions` contains the type of each type name.
    /// A type name stands as a member of the definitions before its own only,
    /// so every step reads an earlier definition or a component of the value.
    fn contains(&self, value: &Value, definitions: &[WrittenType]) -> bool {
        match self {
            WrittenType::Base(base) => base.contains(value),
            WrittenType::Named(index) => definitions[*index].contains(value, definitions),
            WrittenType::Tuple { label, fields } => match value {
                Value::Tuple {
                    label: held,
                    elements,
                } => {
                    label.allows(*held)
                        && fields.len() == elements.len()
                        && fields
                            .iter()
                            .zip(elements)
                            .all(|(field, element)| field.contains(element, definitions))
                }
                _ => false,
            },
            WrittenType::Map { label, fields } => match value {
                Value::Map { label: held, pairs } => {
                    label.allows(*held)
                        && fields.len() == pairs.len()
                        && fields.iter().all(|field| {
                            pairs.iter().any(|pair| {
                                pair.key == field.key
                                    && field.held.contains(&pair.held, definitions)
                            })
                        })
                }
                _ => false,
            },
            WrittenType::Union(members) => members
                .iter()
                .any(|member| member.contains(value, definitions)),
        }
    }
}

impl Display for WrittenType {
    /// Writes the type as a program writes it.
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            WrittenType::Base(base) => f.write_str(base.name()),
            WrittenType::Named(index) => write!(f, "d{index}"),
            WrittenType::Tuple { label, fields } => {
                write!(f, "{}(", label.prefix())?;
                write_list(f, fields)?;
                f.write_str(")")
            }
            WrittenType::Map { label, fields } => {
                write!(f, "{}{{", label.prefix())?;
                write_list(f, fields)?;
                f.write_str("}")
            }
            WrittenType::Union(members) => {
                for (index, member) in members.iter().enumerate() {
                    if index > 0 {
                        f.write_str(" | ")?;
                    }
                    write!(f, "{member}")?;
                }

                Ok(())
            }
        }
    }
}

/// A sequence of choices that is the same in every run.
#[derive(Debug)]
struct Choices {
    /// What the next choice is computed from.
    state: u64,
}

impl Choices {
    /// Starts the sequence of a seed.
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Returns a number below `bound`, which must not be zero.
    fn below(&mut self, bound: usize) -> usize {
        // The steps of SplitMix64.
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;

        let bound = u64::try_from(bound).expect("a length fits 64 bits");
        usize::try_from(mixed % bound).expect("the remainder is below a length")
    }

    /// Returns one of the options.
    fn pick<T>(&mut self, options: &[T]) -> T
    where
        T: Copy,
    {
        options[self.below(options.len())]
    }

    /// Returns a label, or none.
    fn label(&mut self) -> Option<&'static str> {
        match self.below(3) {
            0 => None,
            _ => Some(self.pick(&LABELS)),
        }
    }

    /// Returns some of the keys.
    fn keys(&mut self) -> Vec<&'static str> {
        KEYS.into_iter().filter(|_| self.below(2) == 0).collect()
    }

    /// Returns a value whose structures nest up to `depth` levels.
    fn value(&mut self, depth: usize) -> Value {
        match self.below(if depth == 0 { 5 } else { 10 }) {
            0..5 => Value::Scalar(self.pick(&Scalar::ALL)),
            5..8 => Value::Tuple {
                label: self.label(),
                elements: (0..self.below(3)).map(|_| self.value(depth - 1)).collect(),
            },
            _ => Value::Map {
                label: self.label(),
                pairs: self
                    .keys()
                    .into_iter()
                    .map(|key| Keyed {
                        key,
                        held: self.value(depth - 1),
                    })
                    .collect(),
            },
        }
    }

    /// Returns a value of the type, or `None` if the choices found none.
    ///
    /// `names` is the number of type names that the value may be read through.
    fn value_of(
        &mut self,
        written: &WrittenType,
        definitions: &[WrittenType],
        names: usize,
    ) -> Option<Value> {
        match written {
            WrittenType::Base(Base::Any) => Some(self.value(1)),
            WrittenType::Base(Base::Tuple) => Some(Value::Tuple {
                label: self.label(),
                elements: (0..self.below(3)).map(|_| self.value(0)).collect(),
            }),
            WrittenType::Base(Base::Map) => Some(Value::Map {
                label: self.label(),
                pairs: self
                    .keys()
                    .into_iter()
                    .map(|key| Keyed {
                        key,
                        held: self.value(0),
                    })
                    .collect(),
            }),
            WrittenType::Base(base) => match base.scalars() {
                [] => None,
                scalars => Some(Value::Scalar(self.pick(scalars))),
            },
            WrittenType::Named(index) => {
                self.value_of(&definitions[*index], definitions, names.checked_sub(1)?)
            }
            WrittenType::Tuple { label, fields } => Some(Value::Tuple {
                label: self.label_under(*label),
                elements: fields
                    .iter()
                    .map(|field| self.value_of(field, definitions, names))
                    .collect::<Option<_>>()?,
            }),
            WrittenType::Map { label, fields } => Some(Value::Map {
                label: self.label_under(*label),
                pairs: fields
                    .iter()
                    .map(|field| {
                        Some(Keyed {
                            key: field.key,
                            held: self.value_of(&field.held, definitions, names)?,
                        })
                    })
                    .collect::<Option<_>>()?,
            }),
            WrittenType::Union(members) => {
                let first = self.below(members.len());
                (0..members.len()).find_map(|step| {
                    let member = &members[(first + step) % members.len()];
                    self.value_of(member, definitions, names)
                })
            }
        }
    }

    /// Returns a label that follows the rule.
    fn label_under(&mut self, rule: LabelRule) -> Option<&'static str> {
        match rule {
            LabelRule::Unlabeled => None,
            LabelRule::Any => self.label(),
            LabelRule::Exactly(label) => Some(label),
        }
    }

    /// Returns the first value with one component replaced by the component of the second
    /// value in its place, or `None` if the two are not tuples of one length or maps of
    /// the same keys in the same order, or have no component.
    fn mixed(&mut self, first: &Value, second: &Value) -> Option<Value> {
        match (first, second) {
            (
                Value::Tuple { label, elements },
                Value::Tuple {
                    elements: others, ..
                },
            ) if elements.len() == others.len() && !elements.is_empty() => {
                let place = self.below(elements.len());
                let mut elements = elements.clone();
                elements[place] = others[place].clone();

                Some(Value::Tuple {
                    label: *label,
                    elements,
                })
            }
            (Value::Map { label, pairs }, Value::Map { pairs: others, .. })
                if !pairs.is_empty()
                    && pairs.len() == others.len()
                    && pairs
                        .iter()
                        .zip(others)
                        .all(|(pair, other)| pair.key == other.key) =>
            {
                let place = self.below(pairs.len());
                let mut pairs = pairs.clone();
                pairs[place] = others[place].clone();

                Some(Value::Map {
                    label: *label,
                    pairs,
                })
            }
            _ => None,
        }
    }
}

/// What a generated type is made from.
#[derive(Debug)]
struct TypeWriter {
    /// The choices.
    choices: Choices,
    /// The number of definitions that the program will have.
    planned: usize,
    /// The definitions written so far.
    definitions: Vec<WrittenType>,
}

impl TypeWriter {
    /// Returns a type whose tuple and map types nest up to `depth` levels.
    ///
    /// Its members name only the first `names` definitions.
    /// The fields below them name any definition of the program.
    fn written_type(&mut self, names: usize, depth: usize) -> WrittenType {
        let mut members: Vec<WrittenType> = Vec::new();
        for _ in 0..=self.choices.below(3) {
            members.push(self.member(names, depth));
        }

        if members.len() == 1 {
            return members.remove(0);
        }

        WrittenType::Union(members)
    }

    /// Returns a type that is no union, as [written_type](Self::written_type) describes.
    fn member(&mut self, names: usize, depth: usize) -> WrittenType {
        let kind = self.choices.below(if depth == 0 { 6 } else { 10 });
        if kind < 2 && names > 0 {
            return WrittenType::Named(self.choices.below(names));
        }

        match kind {
            0..6 => WrittenType::Base(self.choices.pick(&Base::ALL)),
            6..9 => WrittenType::Tuple {
                label: self.label_rule(),
                fields: (0..self.choices.below(3))
                    .map(|_| self.written_type(self.planned, depth - 1))
                    .collect(),
            },
            _ => WrittenType::Map {
                label: self.label_rule(),
                fields: self
                    .choices
                    .keys()
                    .into_iter()
                    .map(|key| Keyed {
                        key,
                        held: self.written_type(self.planned, depth - 1),
                    })
                    .collect(),
            },
        }
    }

    /// Returns a rule for the label of a tuple or map type.
    fn label_rule(&mut self) -> LabelRule {
        match self.choices.below(6) {
            0..2 => LabelRule::Unlabeled,
            2 => LabelRule::Any,
            _ => LabelRule::Exactly(self.choices.pick(&LABELS)),
        }
    }
}

/// The parts of a generated program.
#[derive(Debug)]
struct Parts {
    /// The type of each type name, of which the one with index `i` is written `d{i}`.
    definitions: Vec<WrittenType>,
    /// The types that the values are held against.
    types: Vec<WrittenType>,
    /// The values.
    values: Vec<Value>,
}

impl Parts {
    /// Generates the parts from a seed.
    ///
    /// The values are values of the types, values that mix the components of two of those,
    /// and values that are made without regard to the types.
    fn generated(seed: u64) -> Self {
        let mut choices = Choices::new(seed);
        let planned = choices.below(3);
        let mut writer = TypeWriter {
            choices,
            planned,
            definitions: Vec::new(),
        };
        for index in 0..planned {
            let definition = writer.written_type(index, 2);
            writer.definitions.push(definition);
        }
        let types: Vec<WrittenType> = (0..3).map(|_| writer.written_type(planned, 2)).collect();

        let TypeWriter {
            mut choices,
            definitions,
            ..
        } = writer;
        let mut values: Vec<Value> = Vec::new();
        for written in &types {
            for _ in 0..3 {
                values.extend(choices.value_of(written, &definitions, 3));
            }
        }
        let of_types = values.clone();
        for first in &of_types {
            for second in &of_types {
                if let Some(mixed) = choices.mixed(first, second)
                    && !values.contains(&mixed)
                {
                    values.push(mixed);
                }
            }
        }
        values.extend((0..4).map(|_| choices.value(2)));

        Self {
            definitions,
            types,
            values,
        }
    }

    /// Returns the definitions as directives.
    fn definitions_text(&self) -> String {
        self.definitions
            .iter()
            .enumerate()
            .map(|(index, definition)| format!("@type d{index} = {definition} .\n"))
            .collect()
    }

    /// Returns a program that derives `t{i}(n)` if `isType` holds for the value with index
    /// `n` and the type with index `i`.
    fn testing_program(&self) -> String {
        let mut program = self.definitions_text();
        for (index, value) in self.values.iter().enumerate() {
            program += &format!("v({index}, {value}) .\n");
        }
        for (index, written) in self.types.iter().enumerate() {
            program += &format!("t{index}(?n) :- v(?n, ?value), isType(?value, {written}) .\n");
        }

        program
    }

    /// Returns a program that states the value with index `n` as a fact of `p{n}`,
    /// which it declares with the given type.
    fn declaring_program(&self, written: &WrittenType) -> String {
        let mut program = self.definitions_text();
        for (index, value) in self.values.iter().enumerate() {
            program += &format!("@declare p{index}({written}) .\np{index}({value}) .\n");
        }

        program
    }

    /// Panics unless `admitted` is true for exactly the values with an index that the type
    /// contains.
    ///
    /// `use_of_type` says for the message what the type was used in.
    fn assert_admitted(
        &self,
        written: &WrittenType,
        use_of_type: &str,
        admitted: impl Fn(usize) -> bool,
    ) {
        for (index, value) in self.values.iter().enumerate() {
            let contained = written.contains(value, &self.definitions);
            assert_eq!(
                admitted(index),
                contained,
                "{use_of_type} `{written}` and the value `{value}`, with the definitions\n{}",
                self.definitions_text()
            );
        }
    }
}

/// `isType` holds for exactly the values of the tested type.
#[test]
fn a_test_holds_for_exactly_the_values_of_the_type() {
    for seed in 0..PROGRAMS {
        let parts = Parts::generated(seed);
        let mut engine = run(&parts.testing_program());
        for (index, written) in parts.types.iter().enumerate() {
            let held = rows(&mut engine, &format!("t{index}"));
            parts.assert_admitted(written, "a test against", |value| {
                held.contains(&value.to_string())
            });
        }
    }
}

/// A check refuses exactly the facts with a value outside the declared type.
#[test]
fn a_declaration_admits_exactly_the_values_of_the_type() {
    for seed in 0..PROGRAMS {
        let parts = Parts::generated(seed);
        for written in &parts.types {
            let problems = check(&parts.declaring_program(written));
            let mut refused = Vec::new();
            for problem in &problems {
                if problem.code() == codes::FACT_OUTSIDE_DECLARATION {
                    refused.extend(problem.field("name"));
                } else {
                    assert_eq!(problem.severity(), Severity::Warning, "{problem:?}");
                }
            }

            parts.assert_admitted(written, "a declaration as", |value| {
                !refused.contains(&format!("p{value}").as_str())
            });
        }
    }
}

/// A union of two tuple types of one length has the tuples of either type,
/// and no tuple with an element of each. The same holds for map types of the same keys,
/// and for a type of any label beside a type of one label.
#[test]
fn a_union_has_no_value_that_mixes_its_members() {
    let mut engine = run("
        pair((1, 2)) . pair((\"a\", \"b\")) . pair((1, \"b\")) .
        record({k: 1, l: 2}) . record({k: \"a\", l: \"b\"}) . record({k: \"a\", l: 2}) .
        labeled(a(1)) . labeled(b(\"a\")) . labeled(b(1)) . labeled(a(\"a\")) .
        pairs(?x) :- pair(?x), isType(?x, (int, int) | (string, string)) .
        records(?x) :- record(?x), isType(?x, {k: int, l: int} | {k: string, l: string}) .
        labels(?x) :- labeled(?x), isType(?x, _(int) | b(string)) .
    ");
    assert_eq!(count(&mut engine, "pairs"), 2);
    assert_eq!(count(&mut engine, "records"), 2);
    assert_eq!(count(&mut engine, "labels"), 3);

    let problems = check(
        "
        @declare pairs((int, int) | (string, string)) .
        pairs((1, \"b\")) .
    ",
    );
    assert!(
        problems
            .iter()
            .any(|problem| problem.code() == codes::FACT_OUTSIDE_DECLARATION),
        "{problems:?}"
    );
}
