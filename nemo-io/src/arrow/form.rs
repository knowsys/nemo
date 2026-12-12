//! The Arrow forms of the values at the places of a column.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, TimeUnit};

use nemo_physical::value::{MapRef, NumberRef, TimezoneOffset, TupleRef, ValueRef};

use super::{
    Kind, MAP, MIXED, TUPLE, label_parameters,
    number::{Digits, ExactForm},
    tag, tag_with, temporal,
};

/// The name of the entries of an Arrow map.
const ENTRIES: &str = "entries";

/// The name of the keys among the entries of an Arrow map.
const KEY: &str = "key";

/// The name of the values among the entries of an Arrow map.
const VALUE: &str = "value";

/// The Arrow form of the values at one place.
///
/// It has no field if the place has no values, one field if they are of one kind,
/// and otherwise a struct tagged `nemo.any` with one field per kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ValuesForm {
    /// The forms of the fields of the kinds at the place, in the order of the kinds.
    pub(super) fields: Vec<FieldForm>,
    /// The form of the exact numbers at the place.
    pub(super) exact: ExactForm,
}

/// The form of the field of one kind at a place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FieldForm {
    /// The field of a kind other than tuples and maps, in which dates, times and dateTimes are
    /// text.
    Plain(Kind),
    /// The field of the dates as `Date32`.
    Date32,
    /// The field of the times as `Time64` of microseconds.
    Time64,
    /// The field of the dateTimes as `Timestamp` of microseconds,
    /// with the given offset of all dateTimes as its time zone, or without a time zone.
    Timestamp(Option<TimezoneOffset>),
    /// The field of the tuples.
    Tuple(TupleForm),
    /// The field of the maps.
    Map(MapForm),
}

/// The Arrow form of the tuples at a place, which all have the same label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TupleForm {
    /// The label of the tuples, if they have one.
    pub(super) label: Option<Box<str>>,
    /// The Arrow type of the tuples.
    pub(super) layout: TupleLayout,
}

/// The Arrow type of the tuples at a place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TupleLayout {
    /// A list whose elements have the given form.
    List(ValuesForm),
    /// A struct with one field per position, each with the form of the elements there.
    Struct(Vec<ValuesForm>),
}

/// The Arrow form of the maps at a place, which all have the same label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MapForm {
    /// The label of the maps, if they have one.
    pub(super) label: Option<Box<str>>,
    /// The Arrow type of the maps.
    pub(super) layout: MapLayout,
}

/// The Arrow type of the maps at a place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum MapLayout {
    /// An Arrow map.
    Map {
        /// The form of the keys, which is one field.
        keys: ValuesForm,
        /// The form of the values.
        values: ValuesForm,
    },
    /// A struct with one field per key, named by the key,
    /// each with the form of the values under the key.
    Struct(Vec<(Box<str>, ValuesForm)>),
}

impl ValuesForm {
    /// Returns the form of a place whose values are all of one kind other than tuples and maps,
    /// with the given form of the kind's field.
    ///
    /// `exact` is the form of the exact numbers at the place.
    pub(super) fn of_field(field: FieldForm, exact: ExactForm) -> Self {
        Self {
            fields: vec![field],
            exact,
        }
    }

    /// Returns the field of values of this form with the given name.
    ///
    /// The field is nullable if `nullable` is set, and always for a place without values,
    /// whose field has the type `Null`.
    pub(super) fn field(&self, name: impl Into<String>, nullable: bool) -> Field {
        match self.fields.as_slice() {
            [] => Field::new(name, DataType::Null, true),
            [field] => field.field(name, self.exact, nullable),
            _ => Field::new(name, DataType::Struct(self.mixed_fields()), nullable)
                .with_metadata(tag(MIXED)),
        }
    }

    /// Returns the fields of the struct of a place with several kinds, each of them nullable.
    pub(super) fn mixed_fields(&self) -> Fields {
        self.fields
            .iter()
            .map(|field| field.field(field.kind().name(self.exact), self.exact, true))
            .collect()
    }

    /// Returns whether the values of this form can be the keys of an Arrow map,
    /// which is whether they are one field.
    pub(super) fn is_key(&self) -> bool {
        self.fields.len() == 1
    }

    /// Returns the position of the field in which a value is written,
    /// or `None` if it has no form at the place.
    ///
    /// An exact number that the form of the place's exact numbers does not hold,
    /// a date, a time or a dateTime that the native type of its field does not hold,
    /// and a tuple or a map that the form of the place's tuples or maps does not hold,
    /// is written in term syntax.
    pub(super) fn position_of(&self, value: ValueRef<'_>) -> Option<usize> {
        let kind = match value {
            ValueRef::Number(number @ NumberRef::Decimal(_)) => match Digits::of(number) {
                Some(digits) if self.exact.holds(&digits) => Kind::Exact,
                _ => Kind::Term,
            },
            ValueRef::Date(_) | ValueRef::Time(_) | ValueRef::DateTime(_) => {
                let kind = Kind::of(value);
                match self.fields.iter().find(|field| field.kind() == kind) {
                    Some(field) if !field.holds_temporal(value) => Kind::Term,
                    _ => kind,
                }
            }
            ValueRef::Tuple(tuple) => match self.fields.iter().find_map(FieldForm::tuples) {
                Some(form) if form.holds(tuple) => Kind::Tuple,
                _ => Kind::Term,
            },
            ValueRef::Map(map) => match self.fields.iter().find_map(FieldForm::maps) {
                Some(form) if form.holds(map) => Kind::Map,
                _ => Kind::Term,
            },
            value => Kind::of(value),
        };

        self.fields
            .binary_search_by_key(&kind, FieldForm::kind)
            .ok()
    }

    /// Returns whether every one of the values has a form at the place.
    fn holds_all<'a>(&self, mut values: impl Iterator<Item = ValueRef<'a>>) -> bool {
        values.all(|value| self.position_of(value).is_some())
    }
}

impl FieldForm {
    /// Returns the kind of the field.
    pub(super) fn kind(&self) -> Kind {
        match self {
            FieldForm::Plain(kind) => *kind,
            FieldForm::Date32 => Kind::Date,
            FieldForm::Time64 => Kind::Time,
            FieldForm::Timestamp(_) => Kind::DateTime,
            FieldForm::Tuple(_) => Kind::Tuple,
            FieldForm::Map(_) => Kind::Map,
        }
    }

    /// Returns whether a date, a time or a dateTime of the field's kind has a form in the field,
    /// which it has in text, and in a native type if it fits that type.
    fn holds_temporal(&self, value: ValueRef<'_>) -> bool {
        match (self, value) {
            (FieldForm::Date32, ValueRef::Date(date)) => temporal::date32(date).is_some(),
            (FieldForm::Time64, ValueRef::Time(time)) => temporal::time64(time).is_some(),
            (FieldForm::Timestamp(offset), ValueRef::DateTime(datetime)) => {
                datetime.offset() == *offset && temporal::timestamp(datetime).is_some()
            }
            _ => true,
        }
    }

    /// Returns the form of the tuples, or `None` for the field of another kind.
    fn tuples(&self) -> Option<&TupleForm> {
        match self {
            FieldForm::Tuple(form) => Some(form),
            _ => None,
        }
    }

    /// Returns the form of the maps, or `None` for the field of another kind.
    fn maps(&self) -> Option<&MapForm> {
        match self {
            FieldForm::Map(form) => Some(form),
            _ => None,
        }
    }

    /// Returns the field of this form with the given name, which is nullable if `nullable` is
    /// set.
    ///
    /// `exact` is the form of the exact numbers at the field's place.
    pub(super) fn field(&self, name: impl Into<String>, exact: ExactForm, nullable: bool) -> Field {
        match self {
            FieldForm::Plain(kind) => kind.field(name, exact, nullable),
            FieldForm::Date32 => Field::new(name, DataType::Date32, nullable),
            FieldForm::Time64 => {
                Field::new(name, DataType::Time64(TimeUnit::Microsecond), nullable)
            }
            FieldForm::Timestamp(offset) => Field::new(
                name,
                DataType::Timestamp(TimeUnit::Microsecond, offset.map(temporal::zone)),
                nullable,
            ),
            FieldForm::Tuple(form) => {
                let field = Field::new(name, form.data_type(), nullable);
                match (&form.layout, &form.label) {
                    (TupleLayout::List(_), None) => field,
                    (_, label) => {
                        field.with_metadata(tag_with(TUPLE, label_parameters(label.as_deref())))
                    }
                }
            }
            FieldForm::Map(form) => {
                let field = Field::new(name, form.data_type(), nullable);
                match &form.label {
                    None => field,
                    Some(label) => {
                        field.with_metadata(tag_with(MAP, label_parameters(Some(label))))
                    }
                }
            }
        }
    }
}

impl TupleForm {
    /// Returns the Arrow type of the tuples.
    pub(super) fn data_type(&self) -> DataType {
        match &self.layout {
            TupleLayout::List(elements) => DataType::List(Arc::new(
                elements.field(Field::LIST_FIELD_DEFAULT_NAME, false),
            )),
            TupleLayout::Struct(positions) => DataType::Struct(
                positions
                    .iter()
                    .enumerate()
                    .map(|(position, form)| form.field(position.to_string(), false))
                    .collect(),
            ),
        }
    }

    /// Returns whether a tuple has a form in this form of tuples.
    fn holds(&self, tuple: TupleRef<'_>) -> bool {
        tuple.label() == self.label.as_deref()
            && match &self.layout {
                TupleLayout::List(elements) => elements.holds_all(tuple.elements()),
                TupleLayout::Struct(positions) => {
                    tuple.len() == positions.len()
                        && positions
                            .iter()
                            .zip(tuple.elements())
                            .all(|(form, element)| form.position_of(element).is_some())
                }
            }
    }
}

impl MapForm {
    /// Returns the Arrow type of the maps.
    pub(super) fn data_type(&self) -> DataType {
        match &self.layout {
            MapLayout::Map { keys, values } => {
                let entries =
                    Fields::from(vec![keys.field(KEY, false), values.field(VALUE, false)]);
                // Arrow orders the keys of a sorted map by their Arrow values,
                // which is not the order in which Nemo keeps the pairs of a map.
                DataType::Map(
                    Arc::new(Field::new(ENTRIES, DataType::Struct(entries), false)),
                    false,
                )
            }
            MapLayout::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|(name, form)| form.field(name.as_ref(), false))
                    .collect(),
            ),
        }
    }

    /// Returns whether a map has a form in this form of maps.
    fn holds(&self, map: MapRef<'_>) -> bool {
        map.label() == self.label.as_deref()
            && match &self.layout {
                MapLayout::Map { keys, values } => {
                    keys.holds_all(map.pairs().map(|(key, _)| key))
                        && values.holds_all(map.pairs().map(|(_, value)| value))
                }
                MapLayout::Struct(fields) => {
                    map.len() == fields.len()
                        && fields
                            .iter()
                            .zip(map.pairs())
                            .all(|((name, form), (key, value))| {
                                key == ValueRef::String(name) && form.position_of(value).is_some()
                            })
                }
            }
    }
}
