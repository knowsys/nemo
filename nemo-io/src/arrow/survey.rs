//! The surveys of the values at the places of a column, which decide the forms of the places.

use nemo_physical::value::{MapRef, NumberRef, TupleRef, ValueRef};

use super::{
    DEPTH_LIMIT, Kind,
    form::{FieldForm, MapForm, MapLayout, TupleForm, TupleLayout, ValuesForm},
    number::NumberSurvey,
    temporal::TemporalSurvey,
};

/// What the values at one place need of their Arrow form, gathered one value at a time.
#[derive(Debug, Clone, Default)]
pub(super) struct Survey {
    /// The kinds of the values other than exact numbers, tuples and maps, one bit for each kind.
    kinds: u32,
    /// The exact numbers.
    numbers: NumberSurvey,
    /// The dates, times and dateTimes.
    temporal: TemporalSurvey,
    /// The tuples, if their level has forms of its own.
    tuples: Structures<TupleSurvey>,
    /// The maps, if their level has forms of its own.
    maps: Structures<MapSurvey>,
}

impl Survey {
    /// Adds a value at a place that `depth` tuples and maps enclose.
    pub(super) fn add(&mut self, value: ValueRef<'_>, depth: usize) {
        match value {
            ValueRef::Tuple(tuple) if depth < DEPTH_LIMIT => {
                let start = || TupleSurvey::new(tuple.len());
                if let Some(survey) = self.tuples.add(tuple.label(), start) {
                    survey.add(tuple, depth + 1);
                }
            }
            ValueRef::Map(map) if depth < DEPTH_LIMIT => {
                if let Some(survey) = self.maps.add(map.label(), || MapSurvey::new(map)) {
                    survey.add(map, depth + 1);
                }
            }
            ValueRef::Tuple(_) | ValueRef::Map(_) => self.kinds |= Kind::Term.bit(),
            ValueRef::Number(number @ NumberRef::Decimal(_)) => self.numbers.add(number),
            ValueRef::Date(_) | ValueRef::Time(_) | ValueRef::DateTime(_) => {
                self.temporal.add(value);
                self.kinds |= Kind::of(value).bit();
            }
            value => self.kinds |= Kind::of(value).bit(),
        }
    }

    /// Returns the largest scale of an exact number of at most 38 digits.
    pub(super) fn scale(&self) -> u8 {
        self.numbers.scale()
    }

    /// Returns the form of the field of a kind other than tuples and maps,
    /// which the values decide for dates, times and dateTimes.
    pub(super) fn field(&self, kind: Kind) -> FieldForm {
        self.temporal.field(kind)
    }

    /// Returns the form of the values, as the [module](super) describes it.
    pub(super) fn form(&self) -> ValuesForm {
        let mut kinds = self.kinds;
        let (exact, beyond) = self.numbers.form();
        if exact.is_some() {
            kinds |= Kind::Exact.bit();
        }
        if beyond {
            kinds |= Kind::Term.bit();
        }

        let mut tuples = None;
        match &self.tuples {
            Structures::None => {}
            Structures::Same(labeled) => {
                kinds |= Kind::Tuple.bit();
                tuples = Some(labeled.survey.form(labeled.label.as_deref()));
            }
            Structures::Term => kinds |= Kind::Term.bit(),
        }
        let mut maps = None;
        match &self.maps {
            Structures::None => {}
            Structures::Same(labeled) => match labeled.survey.form(labeled.label.as_deref()) {
                Some(form) => {
                    kinds |= Kind::Map.bit();
                    maps = Some(form);
                }
                None => kinds |= Kind::Term.bit(),
            },
            Structures::Term => kinds |= Kind::Term.bit(),
        }

        let fields = Kind::ALL
            .into_iter()
            .filter(|kind| kinds & kind.bit() != 0)
            .map(|kind| match kind {
                Kind::Tuple => FieldForm::Tuple(tuples.take().expect("the tuples have a form")),
                Kind::Map => FieldForm::Map(maps.take().expect("the maps have a form")),
                kind => self.field(kind),
            })
            .collect();

        ValuesForm {
            fields,
            exact: exact.unwrap_or_default(),
        }
    }
}

/// The survey of the tuples or of the maps at a place.
#[derive(Debug, Clone, Default)]
enum Structures<S> {
    /// There are none.
    #[default]
    None,
    /// They all have the same label, and the survey of their contents.
    Same(Box<Labeled<S>>),
    /// Two of them have different labels, so they are written in term syntax.
    Term,
}

/// The label of the tuples or of the maps at a place, and the survey of their contents.
#[derive(Debug, Clone)]
struct Labeled<S> {
    /// The label, if they have one.
    label: Option<Box<str>>,
    /// The survey of their contents.
    survey: S,
}

impl<S> Structures<S> {
    /// Adds a tuple or a map with a label, or without one,
    /// and returns the survey of the contents to add it to,
    /// or `None` if the tuples or maps are written in term syntax.
    ///
    /// `start` creates the survey for the first of them.
    fn add(&mut self, label: Option<&str>, start: impl FnOnce() -> S) -> Option<&mut S> {
        match self {
            Structures::None => {
                *self = Structures::Same(Box::new(Labeled {
                    label: label.map(Box::from),
                    survey: start(),
                }));
            }
            Structures::Same(labeled) if labeled.label.as_deref() != label => {
                *self = Structures::Term;
            }
            Structures::Same(_) | Structures::Term => {}
        }

        match self {
            Structures::Same(labeled) => Some(&mut labeled.survey),
            Structures::None | Structures::Term => None,
        }
    }
}

/// What the elements of the tuples at a place need of their forms.
#[derive(Debug, Clone)]
struct TupleSurvey {
    /// All elements, taken together.
    elements: Survey,
    /// The elements at each position, as long as all tuples have the same number of elements.
    positions: Option<Vec<Survey>>,
}

impl TupleSurvey {
    /// Creates the survey of tuples with the given number of elements, before any is added.
    fn new(length: usize) -> Self {
        Self {
            elements: Survey::default(),
            positions: Some(vec![Survey::default(); length]),
        }
    }

    /// Adds a tuple whose elements are at a place that `depth` tuples and maps enclose.
    fn add(&mut self, tuple: TupleRef<'_>, depth: usize) {
        if self
            .positions
            .as_ref()
            .is_some_and(|positions| positions.len() != tuple.len())
        {
            self.positions = None;
        }

        for (position, element) in tuple.elements().enumerate() {
            self.elements.add(element, depth);
            if let Some(positions) = &mut self.positions {
                positions[position].add(element, depth);
            }
        }
    }

    /// Returns the form of the tuples, which have the given label or none.
    fn form(&self, label: Option<&str>) -> TupleForm {
        let elements = self.elements.form();
        let layout = match &self.positions {
            Some(positions) if elements.fields.len() > 1 => {
                TupleLayout::Struct(positions.iter().map(Survey::form).collect())
            }
            _ => TupleLayout::List(elements),
        };

        TupleForm {
            label: label.map(Box::from),
            layout,
        }
    }
}

/// What the keys and values of the maps at a place need of their forms.
#[derive(Debug, Clone)]
struct MapSurvey {
    /// All keys, taken together.
    keys: Survey,
    /// All values, taken together.
    values: Survey,
    /// Each key, with the values under it,
    /// as long as all maps have the same keys and these are strings.
    by_key: Option<Vec<(Box<str>, Survey)>>,
}

impl MapSurvey {
    /// Creates the survey of maps with the keys of the given map, before any is added.
    fn new(map: MapRef<'_>) -> Self {
        let by_key = map
            .pairs()
            .map(|(key, _)| match key {
                ValueRef::String(key) => Some((Box::from(key), Survey::default())),
                _ => None,
            })
            .collect();

        Self {
            keys: Survey::default(),
            values: Survey::default(),
            by_key,
        }
    }

    /// Adds a map whose keys and values are at places that `depth` tuples and maps enclose.
    fn add(&mut self, map: MapRef<'_>, depth: usize) {
        if self.by_key.as_ref().is_some_and(|by_key| {
            by_key.len() != map.len()
                || by_key
                    .iter()
                    .zip(map.pairs())
                    .any(|((name, _), (key, _))| key != ValueRef::String(name))
        }) {
            self.by_key = None;
        }

        for (index, (key, value)) in map.pairs().enumerate() {
            self.keys.add(key, depth);
            self.values.add(value, depth);
            if let Some(by_key) = &mut self.by_key {
                by_key[index].1.add(value, depth);
            }
        }
    }

    /// Returns the form of the maps, which have the given label or none,
    /// or `None` if they are written in term syntax.
    fn form(&self, label: Option<&str>) -> Option<MapForm> {
        let keys = self.keys.form();
        if !keys.is_key() {
            return None;
        }

        let values = self.values.form();
        let layout = match &self.by_key {
            Some(by_key) if values.fields.len() > 1 => MapLayout::Struct(
                by_key
                    .iter()
                    .map(|(name, survey)| (name.clone(), survey.form()))
                    .collect(),
            ),
            _ => MapLayout::Map { keys, values },
        };

        Some(MapForm {
            label: label.map(Box::from),
            layout,
        })
    }
}
