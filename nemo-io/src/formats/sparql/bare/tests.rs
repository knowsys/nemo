//! Tests of reading QLever's bare values.

use nemo_physical::value::ValueDomain;

use super::*;

/// Each bare form is read as a value of its own datatype.
#[test]
fn bare_forms_get_the_datatype_they_spell() {
    let domain = |cell: &str| value(cell).map(|value| value.domain());
    assert_eq!(domain("1952-03-11T00:00:00Z"), Some(ValueDomain::DateTime));
    assert_eq!(
        domain("2024-03-01T12:30:05.500+05:00"),
        Some(ValueDomain::DateTime)
    );
    assert_eq!(domain("-12345-01-01T00:00:00"), Some(ValueDomain::DateTime));
    assert_eq!(domain("2024-03-01"), Some(ValueDomain::Date));
    assert_eq!(domain("-0044-03-15Z"), Some(ValueDomain::Date));
    assert_eq!(domain("P17958D"), Some(ValueDomain::DayTimeDuration));
    assert_eq!(domain("-PT1H30M"), Some(ValueDomain::DayTimeDuration));
    assert_eq!(value("INF"), Some(DataValue::double(f64::INFINITY)));
    assert_eq!(value("-INF"), Some(DataValue::double(f64::NEG_INFINITY)));
    assert_eq!(value("NaN"), Some(DataValue::double(f64::NAN)));

    // The datatypes without values of their own keep the cell as their lexical form.
    for (cell, datatype) in [
        ("2024-03", G_YEAR_MONTH),
        ("2024-03+01:00", G_YEAR_MONTH),
        ("2024Z", G_YEAR),
        ("-0044-14:00", G_YEAR),
        ("POINT(13.738144 51.049329)", WKT_LITERAL),
        ("POINT(-0.127758 -51.507351)", WKT_LITERAL),
    ] {
        assert_eq!(value(cell), DataValue::other(datatype, cell), "{cell}");
    }
}

/// A cell that only resembles a bare form is not read, so that its row is malformed.
#[test]
fn cells_that_resemble_bare_forms_are_not_read() {
    for cell in [
        // A year without a timezone is a number, and a date needs its parts in full.
        "2024",
        "202-03-01",
        "2024-3-01",
        "2024-03-1",
        "2024-13",
        "2024-00",
        "2024-02-30",
        "2024-03-01T25:00:00",
        "2024+15:00",
        "2024+05:60",
        "2024-03-01é",
        "2024ééé",
        // A year of more than four digits has no leading zero.
        "02024Z",
        "-00044-03",
        // A duration with months is not written bare.
        "P1Y",
        "Paris",
        // A point has two decimal numbers.
        "POINT(13.7)",
        "POINT(13.7 51.0 3)",
        "POINT(13.7  51.0)",
        "POINT(a b)",
        "POINT(13.7 51.)",
        "POINT(13.7 51.0",
        "+INF",
        "inf",
    ] {
        assert_eq!(value(cell), None, "{cell}");
    }
}
