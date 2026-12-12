//! The Arrow forms of exact numbers, which are integers and decimals.

use std::fmt::{self, Write as _};

use arrow::datatypes::DataType;

use nemo_physical::value::NumberRef;

/// The most digits that a `Decimal128` holds.
pub(super) const DECIMAL_DIGITS: u8 = 38;

/// The Arrow type of the exact numbers at a place.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum ExactForm {
    /// 64-bit integers.
    #[default]
    Int64,
    /// Decimals with at most `precision` digits, of which `scale` follow the decimal point.
    Decimal128 {
        /// The number of digits.
        precision: u8,
        /// The number of digits after the decimal point.
        scale: u8,
    },
}

impl ExactForm {
    /// Returns the Arrow type of the form.
    pub(super) fn data_type(self) -> DataType {
        match self {
            ExactForm::Int64 => DataType::Int64,
            ExactForm::Decimal128 { precision, scale } => {
                DataType::Decimal128(precision, scale_of(scale))
            }
        }
    }

    /// Returns whether the form holds an exact number with the given digits.
    pub(super) fn holds(self, digits: &Digits) -> bool {
        match self {
            ExactForm::Int64 => digits.integer_of_64_bits,
            ExactForm::Decimal128 { precision, scale } => {
                digits.scale <= scale && digits.integer <= precision - scale
            }
        }
    }
}

/// Returns a scale of at most 38 as Arrow's type of scales.
pub(super) fn scale_of(scale: u8) -> i8 {
    i8::try_from(scale).expect("a scale of at most 38 digits fits")
}

/// The digits of an exact number of at most 38 digits.
#[derive(Debug, Clone, Copy)]
pub(super) struct Digits {
    /// The number of digits before the decimal point, without leading zeros.
    integer: u8,
    /// The number of digits after the decimal point, without trailing zeros.
    scale: u8,
    /// All digits as one integer, with the number's sign.
    mantissa: i128,
    /// Whether the number is an integer of 64 bits.
    integer_of_64_bits: bool,
}

impl Digits {
    /// Returns the digits of an exact number, or `None` if it has more than 38 digits.
    pub(super) fn of(number: NumberRef<'_>) -> Option<Self> {
        if let Some(integer) = number.to_i64() {
            let integer_digits = integer
                .unsigned_abs()
                .checked_ilog10()
                .map_or(0, |log| log + 1);

            return Some(Self {
                integer: u8::try_from(integer_digits).expect("an i64 has at most 19 digits"),
                scale: 0,
                mantissa: i128::from(integer),
                integer_of_64_bits: true,
            });
        }

        // The canonical form has no exponent.
        let mut text = BoundedText(String::new());
        write!(text, "{number}").ok()?;
        let unsigned = text.0.strip_prefix('-').unwrap_or(&text.0);
        let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let integer = integer.trim_start_matches('0');
        let digits = integer.len() + fraction.len();
        if digits > usize::from(DECIMAL_DIGITS) {
            return None;
        }

        let magnitude: i128 = format!("{integer}{fraction}")
            .parse()
            .expect("at most 38 digits fit an i128");
        Some(Self {
            integer: u8::try_from(integer.len()).expect("at most 38 digits"),
            scale: u8::try_from(fraction.len()).expect("at most 38 digits"),
            mantissa: if text.0.starts_with('-') {
                -magnitude
            } else {
                magnitude
            },
            integer_of_64_bits: false,
        })
    }

    /// Returns the digits as the mantissa of a decimal with the given scale,
    /// which is at least the number's own.
    pub(super) fn mantissa_at(&self, scale: u8) -> i128 {
        self.mantissa * 10i128.pow(u32::from(scale - self.scale))
    }
}

/// A text of at most 41 characters, which refuses to grow longer.
///
/// The canonical form of an exact number of at most 38 digits has at most 41 characters:
/// a sign, a leading `0` and a decimal point besides its digits.
struct BoundedText(String);

impl fmt::Write for BoundedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.0.len() + text.len() > usize::from(DECIMAL_DIGITS) + 3 {
            return Err(fmt::Error);
        }

        self.0.push_str(text);
        Ok(())
    }
}

/// What the exact numbers at one place need of their Arrow form, gathered one number at a time.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NumberSurvey {
    /// Whether a number has more than 38 digits.
    wide: bool,
    /// Whether a number of at most 38 digits is not an integer of 64 bits.
    beyond_64_bits: bool,
    /// The most digits before the decimal point of a number of at most 38 digits.
    integer_digits: Option<u8>,
    /// The largest scale of a number of at most 38 digits.
    scale: u8,
}

impl NumberSurvey {
    /// Adds an exact number to the survey.
    pub(super) fn add(&mut self, number: NumberRef<'_>) {
        match Digits::of(number) {
            Some(digits) => {
                self.beyond_64_bits |= !digits.integer_of_64_bits;
                self.integer_digits = self.integer_digits.max(Some(digits.integer));
                self.scale = self.scale.max(digits.scale);
            }
            None => self.wide = true,
        }
    }

    /// Returns the largest scale of a number of at most 38 digits.
    pub(super) fn scale(&self) -> u8 {
        self.scale
    }

    /// Returns the form of the numbers, or `None` if no number has at most 38 digits,
    /// and whether a number is beyond that form, so that it is written in term syntax.
    pub(super) fn form(&self) -> (Option<ExactForm>, bool) {
        let Some(integer_digits) = self.integer_digits else {
            return (None, self.wide);
        };
        if !self.beyond_64_bits {
            return (Some(ExactForm::Int64), self.wide);
        }

        // Numbers with more integer digits than the precision leaves beside the scale are
        // beyond the form.
        let needed = integer_digits + self.scale;
        let form = ExactForm::Decimal128 {
            precision: needed.clamp(1, DECIMAL_DIGITS),
            scale: self.scale,
        };

        (Some(form), self.wide || needed > DECIMAL_DIGITS)
    }
}
