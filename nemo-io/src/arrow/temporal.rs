//! The Arrow forms of dates, times and dateTimes.

use std::{ops::RangeInclusive, sync::Arc};

use nemo_physical::value::{Date, DateTime, Time, TimezoneOffset, ValueRef};

use super::{Kind, form::FieldForm};

/// The years of the dates and dateTimes that have a native Arrow type.
///
/// Python's `datetime` holds no other year, and pandas, which reads a `Date32` column into it,
/// fails on a file with one.
const YEARS: RangeInclusive<i64> = 1..=9999;

/// The number of milliseconds in a day.
const MILLISECONDS_PER_DAY: i64 = 86_400_000;

/// The number of microseconds in a second.
const MICROSECONDS_PER_SECOND: i64 = 1_000_000;

/// The number of attoseconds in a microsecond.
const ATTOSECONDS_PER_MICROSECOND: u64 = 1_000_000_000_000;

/// Returns a date as `Date32` holds it, as the days since `1970-01-01`,
/// or `None` if the date has an offset or is not in the [YEARS].
pub(super) fn date32(date: Date) -> Option<i32> {
    if date.offset().is_some() || !YEARS.contains(&date.year()) {
        return None;
    }

    // A date without an offset starts at its midnight read as UTC, a whole number of days
    // after the Unix epoch.
    let millis = date.start_of_day().unix_millis()?;
    i32::try_from(millis / MILLISECONDS_PER_DAY).ok()
}

/// Returns a time as `Time64` of microseconds holds it, as the microseconds since midnight,
/// or `None` if the time has an offset or a fraction finer than a microsecond.
pub(super) fn time64(time: Time) -> Option<i64> {
    if time.offset().is_some() {
        return None;
    }

    let seconds = clock_seconds(time.hour(), time.minute(), time.second());
    Some(seconds * MICROSECONDS_PER_SECOND + whole_micros(time.attosecond())?)
}

/// Returns a dateTime as `Timestamp` of microseconds holds it,
/// as the microseconds since `1970-01-01T00:00:00Z`,
/// or `None` if it has a fraction finer than a microsecond,
/// or is not in the [YEARS] both in its own offset and in UTC.
///
/// A dateTime without an offset is counted as if its local time were UTC.
pub(super) fn timestamp(datetime: DateTime) -> Option<i64> {
    let fraction = whole_micros(datetime.attosecond())?;
    let in_utc = datetime.adjust(Some(TimezoneOffset::UTC))?;
    if !YEARS.contains(&datetime.year()) || !YEARS.contains(&in_utc.year()) {
        return None;
    }

    let day = in_utc.date()?.start_of_day().unix_millis()?;
    let seconds = clock_seconds(in_utc.hour(), in_utc.minute(), in_utc.second());
    Some(day * 1_000 + seconds * MICROSECONDS_PER_SECOND + fraction)
}

/// Returns the time zone of a `Timestamp` whose values have an offset,
/// written `+hh:mm` or `-hh:mm` as the Arrow format writes a fixed offset.
///
/// UTC is `+00:00`, since pyarrow and pandas do not read the time zone `Z`.
pub(super) fn zone(offset: TimezoneOffset) -> Arc<str> {
    if offset == TimezoneOffset::UTC {
        Arc::from("+00:00")
    } else {
        Arc::from(offset.to_string())
    }
}

/// Returns the seconds since midnight of a time of day.
fn clock_seconds(hour: u8, minute: u8, second: u8) -> i64 {
    (i64::from(hour) * 60 + i64::from(minute)) * 60 + i64::from(second)
}

/// Returns a fraction of a second in microseconds,
/// or `None` if it is not a whole number of microseconds.
fn whole_micros(attosecond: u64) -> Option<i64> {
    attosecond
        .is_multiple_of(ATTOSECONDS_PER_MICROSECOND)
        .then(|| {
            i64::try_from(attosecond / ATTOSECONDS_PER_MICROSECOND)
                .expect("a fraction of a second is less than a million microseconds")
        })
}

/// What the dates, times and dateTimes at one place need of their Arrow forms,
/// gathered one value at a time.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct TemporalSurvey {
    /// Whether a date does not fit `Date32`.
    dates_as_text: bool,
    /// Whether a time does not fit `Time64` of microseconds.
    times_as_text: bool,
    /// Whether a dateTime does not fit `Timestamp` of microseconds,
    /// or has another offset than the first dateTime.
    datetimes_as_text: bool,
    /// The offset of the first dateTime, which is `Some(None)` for a dateTime without one,
    /// or `None` before the first dateTime.
    offset: Option<Option<TimezoneOffset>>,
}

impl TemporalSurvey {
    /// Adds a value, which counts only if it is a date, a time or a dateTime.
    pub(super) fn add(&mut self, value: ValueRef<'_>) {
        match value {
            ValueRef::Date(date) => self.dates_as_text |= date32(date).is_none(),
            ValueRef::Time(time) => self.times_as_text |= time64(time).is_none(),
            ValueRef::DateTime(datetime) => {
                let first = *self.offset.get_or_insert(datetime.offset());
                self.datetimes_as_text |=
                    datetime.offset() != first || timestamp(datetime).is_none();
            }
            _ => {}
        }
    }

    /// Returns the form of the field of a kind other than tuples and maps,
    /// which is a native Arrow type for dates, times and dateTimes that all fit it.
    pub(super) fn field(&self, kind: Kind) -> FieldForm {
        match kind {
            Kind::Date if !self.dates_as_text => FieldForm::Date32,
            Kind::Time if !self.times_as_text => FieldForm::Time64,
            Kind::DateTime if !self.datetimes_as_text => {
                FieldForm::Timestamp(self.offset.flatten())
            }
            kind => FieldForm::Plain(kind),
        }
    }
}
