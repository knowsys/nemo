//! The builders of the Arrow arrays of the values at the places of a column.

use std::sync::Arc;

use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
        Int64Builder, ListArray, MapArray, NullBufferBuilder, OffsetBufferBuilder, StringBuilder,
        StructArray, Time64MicrosecondBuilder, TimestampMicrosecondBuilder, new_null_array,
    },
    datatypes::{DataType, FieldRef, Fields},
};

use nemo_physical::value::{NumberRef, TimezoneOffset, ValueRef};

use crate::value_format::ValueFormat;

use super::{
    Kind,
    form::{FieldForm, MapLayout, TupleLayout, ValuesForm},
    number::{Digits, ExactForm, scale_of},
    temporal,
};

/// The builder of the array of the values at one place.
#[derive(Debug)]
pub(super) struct ValuesBuilder<'a> {
    /// The form of the values.
    form: &'a ValuesForm,
    /// The builder of each field of the form.
    fields: Vec<FieldBuilder<'a>>,
    /// Which rows have a value, for the struct of a place with several kinds.
    present: NullBufferBuilder,
    /// The number of rows.
    length: usize,
}

impl<'a> ValuesBuilder<'a> {
    /// Creates the builder of values of a form.
    pub(super) fn new(form: &'a ValuesForm) -> Self {
        Self {
            form,
            fields: form
                .fields
                .iter()
                .map(|field| FieldBuilder::new(field, form.exact))
                .collect(),
            present: NullBufferBuilder::new(0),
            length: 0,
        }
    }

    /// Appends a value.
    ///
    /// # Panics
    ///
    /// Panics if the value has no form at the place.
    fn append(&mut self, value: ValueRef<'_>) {
        let position = self
            .form
            .position_of(value)
            .unwrap_or_else(|| panic!("the value {value} has no form at its place"));
        self.append_to(position, value);
    }

    /// Appends a value to the field at the given position, the field in which it is written.
    pub(super) fn append_to(&mut self, position: usize, value: ValueRef<'_>) {
        for (index, field) in self.fields.iter_mut().enumerate() {
            if index == position {
                field.append(value);
            } else {
                field.append_null();
            }
        }
        self.present.append_non_null();
        self.length += 1;
    }

    /// Appends an Arrow null.
    pub(super) fn append_null(&mut self) {
        for field in &mut self.fields {
            field.append_null();
        }
        self.present.append_null();
        self.length += 1;
    }

    /// Returns the array of the rows appended.
    pub(super) fn finish(mut self) -> ArrayRef {
        match self.fields.len() {
            0 => new_null_array(&DataType::Null, self.length),
            1 => self.fields.remove(0).finish(),
            _ => {
                let arrays = self.fields.into_iter().map(FieldBuilder::finish).collect();

                Arc::new(StructArray::new(
                    self.form.mixed_fields(),
                    arrays,
                    self.present.finish(),
                ))
            }
        }
    }
}

/// The builder of the array of one field at a place.
#[derive(Debug)]
enum FieldBuilder<'a> {
    /// Text, written by a format.
    Text {
        /// The texts so far.
        texts: StringBuilder,
        /// The format that writes a value as text.
        format: ValueFormat,
        /// The text of the current value.
        scratch: String,
    },
    /// A struct of two texts, for language strings and literals.
    TextPair {
        /// The kind of the values.
        kind: Kind,
        /// The first texts so far.
        first: StringBuilder,
        /// The second texts so far.
        second: StringBuilder,
        /// Which rows have a value.
        present: NullBufferBuilder,
    },
    /// Booleans.
    Boolean(BooleanBuilder),
    /// 64-bit integers.
    Int64(Int64Builder),
    /// Decimals with the given scale.
    Decimal128(Decimal128Builder, u8),
    /// 32-bit floating-point numbers.
    Float(Float32Builder),
    /// 64-bit floating-point numbers.
    Double(Float64Builder),
    /// Dates as days since the Unix epoch.
    Date32(Date32Builder),
    /// Times as microseconds since midnight.
    Time64(Time64MicrosecondBuilder),
    /// DateTimes with the given offset, or without one, as microseconds since the Unix epoch.
    Timestamp(TimestampMicrosecondBuilder, Option<TimezoneOffset>),
    /// Tuples as lists.
    List {
        /// The field of the elements.
        item: FieldRef,
        /// The offsets of the tuples among the elements.
        offsets: OffsetBufferBuilder<i32>,
        /// The elements so far.
        elements: ValuesBuilder<'a>,
        /// Which rows have a tuple.
        present: NullBufferBuilder,
    },
    /// Tuples as structs with one field per position.
    TupleStruct {
        /// The fields of the struct.
        fields: Fields,
        /// The elements so far at each position.
        positions: Vec<ValuesBuilder<'a>>,
        /// Which rows have a tuple.
        present: NullBufferBuilder,
    },
    /// Maps as Arrow maps.
    Map {
        /// The field of the entries.
        entries: FieldRef,
        /// The offsets of the maps among the entries.
        offsets: OffsetBufferBuilder<i32>,
        /// The keys so far.
        keys: ValuesBuilder<'a>,
        /// The values so far.
        values: ValuesBuilder<'a>,
        /// Which rows have a map.
        present: NullBufferBuilder,
    },
    /// Maps as structs with one field per key.
    MapStruct {
        /// The fields of the struct.
        fields: Fields,
        /// The values so far under each key, in the order of the keys.
        values: Vec<ValuesBuilder<'a>>,
        /// Which rows have a map.
        present: NullBufferBuilder,
    },
}

impl<'a> FieldBuilder<'a> {
    /// Creates the builder of a field.
    ///
    /// `exact` is the form of the exact numbers at the field's place.
    fn new(form: &'a FieldForm, exact: ExactForm) -> Self {
        let kind = match form {
            FieldForm::Plain(kind) => *kind,
            FieldForm::Date32 => return FieldBuilder::Date32(Date32Builder::new()),
            FieldForm::Time64 => return FieldBuilder::Time64(Time64MicrosecondBuilder::new()),
            FieldForm::Timestamp(offset) => {
                return FieldBuilder::Timestamp(
                    TimestampMicrosecondBuilder::new()
                        .with_timezone_opt(offset.map(temporal::zone)),
                    *offset,
                );
            }
            FieldForm::Tuple(tuples) => {
                return match (&tuples.layout, tuples.data_type()) {
                    (TupleLayout::List(elements), DataType::List(item)) => FieldBuilder::List {
                        item,
                        offsets: OffsetBufferBuilder::new(0),
                        elements: ValuesBuilder::new(elements),
                        present: NullBufferBuilder::new(0),
                    },
                    (TupleLayout::Struct(positions), DataType::Struct(fields)) => {
                        FieldBuilder::TupleStruct {
                            fields,
                            positions: positions.iter().map(ValuesBuilder::new).collect(),
                            present: NullBufferBuilder::new(0),
                        }
                    }
                    _ => unreachable!("tuples are lists or structs"),
                };
            }
            FieldForm::Map(maps) => {
                return match (&maps.layout, maps.data_type()) {
                    (MapLayout::Map { keys, values }, DataType::Map(entries, _)) => {
                        FieldBuilder::Map {
                            entries,
                            offsets: OffsetBufferBuilder::new(0),
                            keys: ValuesBuilder::new(keys),
                            values: ValuesBuilder::new(values),
                            present: NullBufferBuilder::new(0),
                        }
                    }
                    (MapLayout::Struct(by_key), DataType::Struct(fields)) => {
                        FieldBuilder::MapStruct {
                            fields,
                            values: by_key
                                .iter()
                                .map(|(_, form)| ValuesBuilder::new(form))
                                .collect(),
                            present: NullBufferBuilder::new(0),
                        }
                    }
                    _ => unreachable!("maps are Arrow maps or structs"),
                };
            }
        };
        if let Some(format) = kind.text_format() {
            return FieldBuilder::Text {
                texts: StringBuilder::new(),
                format,
                scratch: String::new(),
            };
        }

        match (kind, exact) {
            (Kind::LanguageString | Kind::Literal, _) => FieldBuilder::TextPair {
                kind,
                first: StringBuilder::new(),
                second: StringBuilder::new(),
                present: NullBufferBuilder::new(0),
            },
            (Kind::Boolean, _) => FieldBuilder::Boolean(BooleanBuilder::new()),
            (Kind::Exact, ExactForm::Int64) => FieldBuilder::Int64(Int64Builder::new()),
            (Kind::Exact, ExactForm::Decimal128 { precision, scale }) => FieldBuilder::Decimal128(
                Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale_of(scale))
                    .expect("the scale is at most the precision, which is at most 38"),
                scale,
            ),
            (Kind::Float, _) => FieldBuilder::Float(Float32Builder::new()),
            (Kind::Double, _) => FieldBuilder::Double(Float64Builder::new()),
            _ => unreachable!("every other kind is text"),
        }
    }

    /// Appends a value of the builder's kind.
    ///
    /// # Panics
    ///
    /// Panics if the value is not of the builder's kind,
    /// or if a value inside a tuple or a map has no form at its place.
    fn append(&mut self, value: ValueRef<'_>) {
        match (self, value) {
            (
                FieldBuilder::Text {
                    texts,
                    format,
                    scratch,
                },
                value,
            ) => {
                scratch.clear();
                if !format.write_into(value, scratch) {
                    mismatch(value);
                }
                texts.append_value(scratch.as_str());
            }
            (
                FieldBuilder::TextPair {
                    kind,
                    first,
                    second,
                    present,
                },
                value,
            ) => {
                let (one, two) = match (*kind, value) {
                    (Kind::LanguageString, ValueRef::LanguageString(text)) => {
                        (text.text(), text.language())
                    }
                    (Kind::Literal, ValueRef::Other(literal)) => {
                        (literal.lexical(), literal.datatype())
                    }
                    _ => mismatch(value),
                };
                first.append_value(one);
                second.append_value(two);
                present.append_non_null();
            }
            (FieldBuilder::Boolean(builder), ValueRef::Boolean(value)) => {
                builder.append_value(value);
            }
            (FieldBuilder::Int64(builder), ValueRef::Number(number)) => {
                builder.append_value(number.to_i64().unwrap_or_else(|| mismatch(value)));
            }
            (FieldBuilder::Decimal128(builder, scale), ValueRef::Number(number)) => {
                let digits = Digits::of(number).unwrap_or_else(|| mismatch(value));
                builder.append_value(digits.mantissa_at(*scale));
            }
            (FieldBuilder::Float(builder), ValueRef::Number(NumberRef::Float(value))) => {
                builder.append_value(value.get());
            }
            (FieldBuilder::Double(builder), ValueRef::Number(NumberRef::Double(value))) => {
                builder.append_value(value.get());
            }
            (FieldBuilder::Date32(builder), ValueRef::Date(date)) => {
                builder.append_value(temporal::date32(date).unwrap_or_else(|| mismatch(value)));
            }
            (FieldBuilder::Time64(builder), ValueRef::Time(time)) => {
                builder.append_value(temporal::time64(time).unwrap_or_else(|| mismatch(value)));
            }
            (FieldBuilder::Timestamp(builder, offset), ValueRef::DateTime(datetime))
                if datetime.offset() == *offset =>
            {
                builder
                    .append_value(temporal::timestamp(datetime).unwrap_or_else(|| mismatch(value)));
            }
            (
                FieldBuilder::List {
                    offsets,
                    elements,
                    present,
                    ..
                },
                ValueRef::Tuple(tuple),
            ) => {
                for element in tuple.elements() {
                    elements.append(element);
                }
                offsets.push_length(tuple.len());
                present.append_non_null();
            }
            (
                FieldBuilder::TupleStruct {
                    positions, present, ..
                },
                ValueRef::Tuple(tuple),
            ) => {
                for (position, element) in positions.iter_mut().zip(tuple.elements()) {
                    position.append(element);
                }
                present.append_non_null();
            }
            (
                FieldBuilder::Map {
                    offsets,
                    keys,
                    values,
                    present,
                    ..
                },
                ValueRef::Map(map),
            ) => {
                for (key, value) in map.pairs() {
                    keys.append(key);
                    values.append(value);
                }
                offsets.push_length(map.len());
                present.append_non_null();
            }
            (
                FieldBuilder::MapStruct {
                    values, present, ..
                },
                ValueRef::Map(map),
            ) => {
                for (under_key, (_, value)) in values.iter_mut().zip(map.pairs()) {
                    under_key.append(value);
                }
                present.append_non_null();
            }
            _ => mismatch(value),
        }
    }

    /// Appends a row in which the field is not set.
    fn append_null(&mut self) {
        match self {
            FieldBuilder::Text { texts, .. } => texts.append_null(),
            FieldBuilder::TextPair {
                first,
                second,
                present,
                ..
            } => {
                // The texts are not nullable, so a row in which the struct is not set holds
                // empty texts.
                first.append_value("");
                second.append_value("");
                present.append_null();
            }
            FieldBuilder::Boolean(builder) => builder.append_null(),
            FieldBuilder::Int64(builder) => builder.append_null(),
            FieldBuilder::Decimal128(builder, _) => builder.append_null(),
            FieldBuilder::Float(builder) => builder.append_null(),
            FieldBuilder::Double(builder) => builder.append_null(),
            FieldBuilder::Date32(builder) => builder.append_null(),
            FieldBuilder::Time64(builder) => builder.append_null(),
            FieldBuilder::Timestamp(builder, _) => builder.append_null(),
            FieldBuilder::List {
                offsets, present, ..
            }
            | FieldBuilder::Map {
                offsets, present, ..
            } => {
                offsets.push_length(0);
                present.append_null();
            }
            // The fields of the struct are not nullable, but Arrow admits their nulls in the
            // rows in which the struct is not set.
            FieldBuilder::TupleStruct {
                positions: builders,
                present,
                ..
            }
            | FieldBuilder::MapStruct {
                values: builders,
                present,
                ..
            } => {
                for builder in builders {
                    builder.append_null();
                }
                present.append_null();
            }
        }
    }

    /// Returns the array of the values appended.
    fn finish(self) -> ArrayRef {
        match self {
            FieldBuilder::Text { mut texts, .. } => Arc::new(texts.finish()),
            FieldBuilder::TextPair {
                kind,
                mut first,
                mut second,
                mut present,
            } => {
                let field = kind.field("", ExactForm::Int64, true);
                let DataType::Struct(fields) = field.data_type() else {
                    unreachable!("language strings and literals are structs");
                };
                let arrays: Vec<ArrayRef> =
                    vec![Arc::new(first.finish()), Arc::new(second.finish())];

                Arc::new(StructArray::new(fields.clone(), arrays, present.finish()))
            }
            FieldBuilder::Boolean(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Int64(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Decimal128(mut builder, _) => Arc::new(builder.finish()),
            FieldBuilder::Float(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Double(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Date32(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Time64(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Timestamp(mut builder, _) => Arc::new(builder.finish()),
            FieldBuilder::List {
                item,
                offsets,
                elements,
                mut present,
            } => Arc::new(ListArray::new(
                item,
                offsets.finish(),
                elements.finish(),
                present.finish(),
            )),
            FieldBuilder::TupleStruct {
                fields,
                positions: builders,
                mut present,
            }
            | FieldBuilder::MapStruct {
                fields,
                values: builders,
                mut present,
            } => Arc::new(StructArray::new(
                fields,
                builders.into_iter().map(ValuesBuilder::finish).collect(),
                present.finish(),
            )),
            FieldBuilder::Map {
                entries,
                offsets,
                keys,
                values,
                mut present,
            } => {
                let DataType::Struct(fields) = entries.data_type() else {
                    unreachable!("the entries of an Arrow map are structs");
                };
                let pairs =
                    StructArray::new(fields.clone(), vec![keys.finish(), values.finish()], None);

                Arc::new(MapArray::new(
                    entries,
                    offsets.finish(),
                    pairs,
                    present.finish(),
                    false,
                ))
            }
        }
    }
}

/// Panics because a value is not of the kind of the field that it was given to.
fn mismatch(value: ValueRef<'_>) -> ! {
    panic!("the value {value} is not of the field's kind")
}
