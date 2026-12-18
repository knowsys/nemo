//! Short documentation of the builtins, for an editor to show to someone writing a program.

use crate::model::{AggregateKind, Operator};

/// The documentation of a builtin operator or aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuiltinDocumentation {
    /// The ways to call the builtin, one signature per entry, in the type syntax of
    /// declarations.
    ///
    /// Examples are `STRLEN(text: string | langstring) -> int`,
    /// and `number + number -> number` for an infix operator.
    /// A trailing `…` means that the argument before it may be repeated.
    ///
    /// The signatures with the same number of arguments name every type that each argument
    /// can have.
    pub signatures: &'static [&'static str],
    /// What the builtin computes, in a sentence or two.
    pub summary: &'static str,
}

/// Returns the documentation with the given signatures and summary.
const fn doc(signatures: &'static [&'static str], summary: &'static str) -> BuiltinDocumentation {
    BuiltinDocumentation {
        signatures,
        summary,
    }
}

impl Operator {
    /// Returns the documentation of the builtin.
    pub fn documentation(&self) -> BuiltinDocumentation {
        match self {
            Operator::Equal => doc(
                &["any = any -> bool"],
                "Whether two values are the same term. \
                 Values of different types are different terms, never an error.",
            ),
            Operator::Unequal => doc(
                &["any != any -> bool"],
                "Whether two values are different terms.",
            ),
            Operator::ValueEqual => doc(
                &["any == any -> bool"],
                "Whether two values are equal as values: numbers compare across their types \
                 (`1 == 1.0`), points in time by their instant, durations by their length, \
                 and tuples and maps element by element. \
                 Values of different types are unequal, never an error, \
                 except a literal of an unknown datatype beside another literal.",
            ),
            Operator::ValueUnequal => doc(
                &["any !== any -> bool"],
                "Whether two values are unequal as values, the negation of `==`.",
            ),
            Operator::Greater => doc(
                &[
                    "number > number -> bool",
                    "string > string -> bool",
                    "bool > bool -> bool",
                    "datetime > datetime -> bool",
                    "date > date -> bool",
                    "time > time -> bool",
                    "daytimeduration > daytimeduration -> bool",
                    "yearmonthduration > yearmonthduration -> bool",
                    "tuple > tuple -> bool",
                ],
                "Whether the first value is greater than the second. \
                 Numbers compare across their types, and so do durations; \
                 strings, booleans, points in time and tuples compare within their type.",
            ),
            Operator::GreaterEq => doc(
                &[
                    "number >= number -> bool",
                    "string >= string -> bool",
                    "bool >= bool -> bool",
                    "datetime >= datetime -> bool",
                    "date >= date -> bool",
                    "time >= time -> bool",
                    "daytimeduration >= daytimeduration -> bool",
                    "yearmonthduration >= yearmonthduration -> bool",
                    "tuple >= tuple -> bool",
                ],
                "Whether the first value is greater than or equal to the second, \
                 in the order of `>`.",
            ),
            Operator::Less => doc(
                &[
                    "number < number -> bool",
                    "string < string -> bool",
                    "bool < bool -> bool",
                    "datetime < datetime -> bool",
                    "date < date -> bool",
                    "time < time -> bool",
                    "daytimeduration < daytimeduration -> bool",
                    "yearmonthduration < yearmonthduration -> bool",
                    "tuple < tuple -> bool",
                ],
                "Whether the first value is less than the second, in the order of `>`.",
            ),
            Operator::LessEq => doc(
                &[
                    "number <= number -> bool",
                    "string <= string -> bool",
                    "bool <= bool -> bool",
                    "datetime <= datetime -> bool",
                    "date <= date -> bool",
                    "time <= time -> bool",
                    "daytimeduration <= daytimeduration -> bool",
                    "yearmonthduration <= yearmonthduration -> bool",
                    "tuple <= tuple -> bool",
                ],
                "Whether the first value is less than or equal to the second, \
                 in the order of `>`.",
            ),
            Operator::Add => doc(
                &[
                    "number + number -> number",
                    "daytimeduration + daytimeduration -> daytimeduration",
                    "yearmonthduration + yearmonthduration -> yearmonthduration | daytimeduration",
                    "datetime + duration -> datetime",
                    "date + duration -> date",
                    "time + daytimeduration -> time",
                    "duration + datetime -> datetime",
                    "duration + date -> date",
                    "daytimeduration + time -> time",
                ],
                "The sum. Two integers sum to an integer, and other numbers to the wider type. \
                 Durations add up within their kind, \
                 and a yearMonthDuration that becomes zero is a dayTimeDuration. \
                 A duration moves a point in time, and a time only by a dayTimeDuration. \
                 `SUM(…)` adds any number of arguments.",
            ),
            Operator::Subtract => doc(
                &[
                    "number - number -> number",
                    "daytimeduration - daytimeduration -> daytimeduration",
                    "yearmonthduration - yearmonthduration -> yearmonthduration | daytimeduration",
                    "datetime - duration -> datetime",
                    "date - duration -> date",
                    "time - daytimeduration -> time",
                    "datetime - datetime -> daytimeduration",
                    "date - date -> daytimeduration",
                    "time - time -> daytimeduration",
                ],
                "The difference. Durations are subtracted within their kind, \
                 and a yearMonthDuration that becomes zero is a dayTimeDuration. \
                 A duration moves a point in time back, and a time only by a dayTimeDuration. \
                 Two points in time of one type are a dayTimeDuration apart.",
            ),
            Operator::Multiply => doc(
                &[
                    "number * number -> number",
                    "daytimeduration * number -> daytimeduration",
                    "yearmonthduration * number -> yearmonthduration | daytimeduration",
                    "number * daytimeduration -> daytimeduration",
                    "number * yearmonthduration -> yearmonthduration | daytimeduration",
                ],
                "The product. A duration keeps its kind, \
                 and a yearMonthDuration that becomes zero is a dayTimeDuration. \
                 `PRODUCT(…)` multiplies any number of arguments.",
            ),
            Operator::Divide => doc(
                &[
                    "number / number -> number",
                    "daytimeduration / number -> daytimeduration",
                    "yearmonthduration / number -> yearmonthduration | daytimeduration",
                    "daytimeduration / daytimeduration -> decimal",
                    "yearmonthduration / yearmonthduration -> decimal",
                ],
                "The quotient. Integers divide exactly, into a decimal. \
                 A duration divided by a number keeps its kind, \
                 and a yearMonthDuration that becomes zero is a dayTimeDuration. \
                 Two durations of one kind divide into their ratio. Dividing by zero is an error.",
            ),
            Operator::Negate => doc(
                &["INVERTSIGN(x: number) -> number"],
                "The number with its sign flipped.",
            ),
            Operator::Abs => doc(&["ABS(x: number) -> number"], "The absolute value."),
            Operator::Max => doc(
                &["MAX(x: number, …) -> number"],
                "The largest argument, as a value of the widest type among the arguments.",
            ),
            Operator::Min => doc(
                &["MIN(x: number, …) -> number"],
                "The smallest argument, as a value of the widest type among the arguments.",
            ),
            Operator::And => doc(
                &["AND(a: bool | number | string | langstring, …) -> bool"],
                "Whether every argument is true. \
                 A number is true unless it is zero or NaN, and a string unless it is empty. \
                 A false argument decides the result even if another is an error.",
            ),
            Operator::Or => doc(
                &["OR(a: bool | number | string | langstring, …) -> bool"],
                "Whether some argument is true, with numbers and strings true as for `AND`. \
                 A true argument decides the result even if another is an error.",
            ),
            Operator::Not => doc(
                &["NOT(a: bool | number | string | langstring) -> bool"],
                "The negation, with numbers and strings true as for `AND`. \
                 An atom is negated with `~p(…)`, `not p(…)` or `NOT p(…)`.",
            ),
            Operator::IsIri => doc(&["isIri(x: any) -> bool"], "Whether the value is an IRI."),
            Operator::IsNumeric => doc(
                &["isNumeric(x: any) -> bool"],
                "Whether the value is a number of any type.",
            ),
            Operator::StringLength => doc(
                &["STRLEN(text: string | langstring) -> int"],
                "The number of characters of the string.",
            ),
            Operator::UpperCase => doc(
                &["UCASE(text: string | langstring) -> string | langstring"],
                "The string in upper case. A language-tagged string keeps its tag.",
            ),
            Operator::LowerCase => doc(
                &["LCASE(text: string | langstring) -> string | langstring"],
                "The string in lower case. A language-tagged string keeps its tag.",
            ),
            Operator::Contains => doc(
                &[
                    "CONTAINS(text: string, part: string) -> bool",
                    "CONTAINS(text: langstring, part: string | langstring) -> bool",
                ],
                "Whether the string contains the part. \
                 The part of a language-tagged string is plain or has its tag.",
            ),
            Operator::StartsWith => doc(
                &[
                    "STRSTARTS(text: string, prefix: string) -> bool",
                    "STRSTARTS(text: langstring, prefix: string | langstring) -> bool",
                ],
                "Whether the string starts with the prefix. \
                 The prefix of a language-tagged string is plain or has its tag.",
            ),
            Operator::EndsWith => doc(
                &[
                    "STRENDS(text: string, suffix: string) -> bool",
                    "STRENDS(text: langstring, suffix: string | langstring) -> bool",
                ],
                "Whether the string ends with the suffix. \
                 The suffix of a language-tagged string is plain or has its tag.",
            ),
            Operator::Concat => doc(
                &["CONCAT(text: string | langstring, …) -> string | langstring"],
                "The strings joined end to end. \
                 The result has a language tag if all the strings have that tag.",
            ),
            Operator::Str => doc(
                &[
                    "STR(x: iri | string | langstring | bool | number | datetime | date | time | \
                     duration) -> string",
                ],
                "The lexical form of an IRI or a literal as a plain string: \
                 an IRI without its brackets, a literal without its datatype.",
            ),
            Operator::IsString => doc(
                &["isString(x: any) -> bool"],
                "Whether the value is a plain string.",
            ),
            Operator::IsInteger => doc(
                &["isInteger(x: any) -> bool"],
                "Whether the value is an integer.",
            ),
            Operator::IsFloat => doc(
                &["isFloat(x: any) -> bool"],
                "Whether the value is a 32-bit float.",
            ),
            Operator::IsDouble => doc(
                &["isDouble(x: any) -> bool"],
                "Whether the value is a 64-bit double.",
            ),
            Operator::IsNull => doc(
                &["isNull(x: any) -> bool"],
                "Whether the value is a null: a value that an existential rule invented, \
                 or a blank node read from RDF.",
            ),
            Operator::IsDecimal => doc(
                &["isDecimal(x: any) -> bool"],
                "Whether the value is a decimal number. Integers are decimals.",
            ),
            Operator::IsBoolean => doc(
                &["isBoolean(x: any) -> bool"],
                "Whether the value is a boolean.",
            ),
            Operator::IsLangString => doc(
                &["isLangString(x: any) -> bool"],
                "Whether the value is a language-tagged string.",
            ),
            Operator::IsDateTime => doc(
                &["isDateTime(x: any) -> bool"],
                "Whether the value is a dateTime.",
            ),
            Operator::IsDate => doc(&["isDate(x: any) -> bool"], "Whether the value is a date."),
            Operator::IsTime => doc(&["isTime(x: any) -> bool"], "Whether the value is a time."),
            Operator::IsDuration => doc(
                &["isDuration(x: any) -> bool"],
                "Whether the value is a duration of any kind.",
            ),
            Operator::IsDayTimeDuration => doc(
                &["isDayTimeDuration(x: any) -> bool"],
                "Whether the value is a dayTimeDuration: a duration without months.",
            ),
            Operator::IsYearMonthDuration => doc(
                &["isYearMonthDuration(x: any) -> bool"],
                "Whether the value is a yearMonthDuration: a duration of months only.",
            ),
            Operator::Datatype => doc(
                &[
                    "DATATYPE(literal: string | langstring | bool | number | datetime | date | \
                     time | duration) -> iri",
                ],
                "The datatype IRI of a literal of any type, such as `xsd:integer`.",
            ),
            Operator::FullStr => doc(
                &["fullStr(x: any) -> string"],
                "The value as a term, in a plain string: `fullStr(2.5d)` is `\"2.5d\"`, a string \
                 keeps its quotes, and an IRI that is not a bare name its angle brackets.",
            ),
            Operator::Lang => doc(
                &[
                    "LANG(literal: string | langstring | bool | number | datetime | date | time | \
                     duration) -> string",
                ],
                "The language tag of a string, or the empty string for a literal without one.",
            ),
            Operator::StrLang => doc(
                &["STRLANG(text: string, language: string) -> langstring"],
                "The string tagged with the language.",
            ),
            Operator::LangMatches => doc(
                &["langMatches(tag: string, range: string) -> bool"],
                "Whether a language tag matches a language range, as in SPARQL: \
                 `\"en\"` matches `en-GB`, and `\"*\"` matches any tag.",
            ),
            Operator::StrDt => doc(
                &["STRDT(lexical: string, datatype: iri) -> any"],
                "The literal of the lexical form and the datatype. \
                 The datatype decides the type of the result.",
            ),
            Operator::CastInt => doc(
                &["INT(x: string | bool | number) -> int"],
                "The value as an integer: a number without its fraction, a boolean as 1 or 0, \
                 or a string that reads as one.",
            ),
            Operator::CastFloat => doc(
                &["FLOAT(x: string | bool | number) -> float"],
                "The value as a 32-bit float: a number, a boolean as 1 or 0, \
                 or a string that reads as one.",
            ),
            Operator::CastDouble => doc(
                &["DOUBLE(x: string | bool | number) -> double"],
                "The value as a 64-bit double: a number, a boolean as 1 or 0, \
                 or a string that reads as one.",
            ),
            Operator::CastIri => doc(
                &["IRI(text: string | iri) -> iri"],
                "The string as an IRI, or the IRI itself.",
            ),
            Operator::CastDateTime => doc(
                &["DATETIME(x: string | datetime | date) -> datetime"],
                "The value as a dateTime: a dateTime, a date, or a string that reads as one.",
            ),
            Operator::CastDate => doc(
                &["DATE(x: string | datetime | date) -> date"],
                "The value as a date: a date, the day of a dateTime, \
                 or a string that reads as one.",
            ),
            Operator::CastTime => doc(
                &["TIME(x: string | datetime | time) -> time"],
                "The value as a time: a time, the time of day of a dateTime, \
                 or a string that reads as one.",
            ),
            Operator::CastDuration => doc(
                &["DURATION(x: string | duration) -> duration"],
                "The value as a duration: a duration, or a string that reads as one.",
            ),
            Operator::CastDayTimeDuration => doc(
                &["DAYTIMEDURATION(x: string | duration) -> daytimeduration"],
                "The value as a dayTimeDuration: the days and time of a duration, \
                 or a string that reads as one.",
            ),
            Operator::CastYearMonthDuration => doc(
                &["YEARMONTHDURATION(x: string | duration) -> yearmonthduration | daytimeduration"],
                "The value as a yearMonthDuration: the years and months of a duration, \
                 or a string that reads as one. The zero duration is a dayTimeDuration.",
            ),
            Operator::Round => doc(
                &[
                    "ROUND(x: decimal) -> int",
                    "ROUND(x: double) -> double",
                    "ROUND(x: float) -> float",
                ],
                "The number rounded to the nearest integer, halves up: `ROUND(-2.5)` is `-2`. \
                 A decimal becomes an integer, a double or a float stays one.",
            ),
            Operator::Pow => doc(
                &["POW(base: number, exponent: number) -> number"],
                "The base raised to the exponent. \
                 An exact base under a non-negative integer exponent stays exact; \
                 every other power is a double.",
            ),
            Operator::Log => doc(
                &["LOG(x: number, base: number) -> double"],
                "The logarithm of the number in the base.",
            ),
            Operator::Sin => doc(
                &[
                    "SIN(x: decimal | double) -> double",
                    "SIN(x: float) -> float",
                ],
                "The sine of an angle in radians.",
            ),
            Operator::Sqrt => doc(
                &[
                    "SQRT(x: decimal | double) -> double",
                    "SQRT(x: float) -> float",
                ],
                "The square root.",
            ),
            Operator::Cos => doc(
                &[
                    "COS(x: decimal | double) -> double",
                    "COS(x: float) -> float",
                ],
                "The cosine of an angle in radians.",
            ),
            Operator::Tan => doc(
                &[
                    "TAN(x: decimal | double) -> double",
                    "TAN(x: float) -> float",
                ],
                "The tangent of an angle in radians.",
            ),
            Operator::Ceil => doc(
                &[
                    "CEIL(x: decimal) -> int",
                    "CEIL(x: double) -> double",
                    "CEIL(x: float) -> float",
                ],
                "The number rounded up to an integer. \
                 A decimal becomes an integer, a double or a float stays one.",
            ),
            Operator::Floor => doc(
                &[
                    "FLOOR(x: decimal) -> int",
                    "FLOOR(x: double) -> double",
                    "FLOOR(x: float) -> float",
                ],
                "The number rounded down to an integer. \
                 A decimal becomes an integer, a double or a float stays one.",
            ),
            Operator::Rem => doc(
                &["REM(x: int, divisor: int) -> int"],
                "The remainder of dividing the integer by the divisor.",
            ),
            Operator::BitAnd => doc(
                &["BITAND(x: int, …) -> int"],
                "The bitwise and of the integers.",
            ),
            Operator::BitOr => doc(
                &["BITOR(x: int, …) -> int"],
                "The bitwise or of the integers.",
            ),
            Operator::BitXor => doc(
                &["BITXOR(x: int, …) -> int"],
                "The bitwise exclusive or of the integers.",
            ),
            Operator::BitShl => doc(
                &["BITSHL(x: int, bits: int) -> int"],
                "The integer shifted left by the number of bits.",
            ),
            Operator::BitShr => doc(
                &["BITSHR(x: int, bits: int) -> int"],
                "The integer shifted right by the number of bits, keeping its sign.",
            ),
            Operator::Luka => doc(
                &["LUKA(x: number, …) -> double"],
                "The Łukasiewicz t-norm of the arguments: \
                 their sum minus one less than their count, but at least 0.",
            ),
            Operator::Compare => doc(
                &[
                    "COMPARE(a: number, b: number) -> int",
                    "COMPARE(a: string, b: string) -> int",
                    "COMPARE(a: bool, b: bool) -> int",
                    "COMPARE(a: datetime, b: datetime) -> int",
                    "COMPARE(a: date, b: date) -> int",
                    "COMPARE(a: time, b: time) -> int",
                    "COMPARE(a: daytimeduration, b: daytimeduration) -> int",
                    "COMPARE(a: yearmonthduration, b: yearmonthduration) -> int",
                    "COMPARE(a: tuple, b: tuple) -> int",
                ],
                "-1, 0 or 1 as the first value is less than, equal to, \
                 or greater than the second, in the order of `<`.",
            ),
            Operator::Levenshtein => doc(
                &["LEVENSHTEIN(a: string | langstring, b: string | langstring) -> int"],
                "The edit distance of the strings: the fewest insertions, deletions and \
                 substitutions of single characters that turn one into the other.",
            ),
            Operator::StrRev => doc(
                &["STRREV(text: string | langstring) -> string | langstring"],
                "The string reversed. A language-tagged string keeps its tag.",
            ),
            Operator::Trim => doc(
                &["STRTRIM(text: string | langstring) -> string | langstring"],
                "The string without leading and trailing whitespace. \
                 A language-tagged string keeps its tag.",
            ),
            Operator::TrimStart => doc(
                &["STRTRIMSTART(text: string | langstring) -> string | langstring"],
                "The string without leading whitespace. A language-tagged string keeps its tag.",
            ),
            Operator::TrimEnd => doc(
                &["STRTRIMEND(text: string | langstring) -> string | langstring"],
                "The string without trailing whitespace. A language-tagged string keeps its tag.",
            ),
            Operator::StrBefore => doc(
                &[
                    "STRBEFORE(text: string, separator: string) -> string",
                    "STRBEFORE(text: langstring, separator: string | langstring) -> \
                     langstring | string",
                ],
                "The part of the string before the first occurrence of the separator, \
                 with the string's language tag, or the plain empty string if it does not occur. \
                 The separator of a language-tagged string is plain or has its tag.",
            ),
            Operator::StrAfter => doc(
                &[
                    "STRAFTER(text: string, separator: string) -> string",
                    "STRAFTER(text: langstring, separator: string | langstring) -> \
                     langstring | string",
                ],
                "The part of the string after the first occurrence of the separator, \
                 with the string's language tag, or the plain empty string if it does not occur. \
                 The separator of a language-tagged string is plain or has its tag.",
            ),
            Operator::UriEncode => doc(
                &["URIENCODE(text: string | langstring) -> string"],
                "The string percent-encoded for use in a URI.",
            ),
            Operator::UriDecode => doc(
                &["URIDECODE(text: string | langstring) -> string"],
                "The string with its percent-encodings decoded.",
            ),
            Operator::Substr => doc(
                &[
                    "SUBSTR(text: string | langstring, start: int) -> string | langstring",
                    "SUBSTR(text: string | langstring, start: int, length: int) -> \
                     string | langstring",
                ],
                "The part of the string from the 1-based position on, \
                 to its end or of the given length. A language-tagged string keeps its tag.",
            ),
            Operator::Regex => doc(
                &[
                    "REGEX(text: string | langstring, pattern: string) -> bool",
                    "REGEX(text: string | langstring, pattern: string, flags: string) -> bool",
                ],
                "Whether the regular expression matches a part of the string. \
                 The flag `i` ignores case, and `q` reads the pattern literally.",
            ),
            Operator::Replace => doc(
                &[
                    "REPLACE(text: string | langstring, pattern: string, replacement: string) -> \
                     string | langstring",
                    "REPLACE(text: string | langstring, pattern: string, replacement: string, \
                     flags: string) -> string | langstring",
                ],
                "The string with every match of the regular expression replaced. \
                 The replacement refers to groups as `$1`. The flags are those of `REGEX`. \
                 A language-tagged string keeps its tag.",
            ),
            Operator::Md5 => doc(
                &["MD5(text: string) -> string"],
                "The MD5 digest of the string, in hexadecimal.",
            ),
            Operator::Sha1 => doc(
                &["SHA1(text: string) -> string"],
                "The SHA-1 digest of the string, in hexadecimal.",
            ),
            Operator::Sha256 => doc(
                &["SHA256(text: string) -> string"],
                "The SHA-256 digest of the string, in hexadecimal.",
            ),
            Operator::Sha384 => doc(
                &["SHA384(text: string) -> string"],
                "The SHA-384 digest of the string, in hexadecimal.",
            ),
            Operator::Sha512 => doc(
                &["SHA512(text: string) -> string"],
                "The SHA-512 digest of the string, in hexadecimal.",
            ),
            Operator::Year => doc(
                &["YEAR(x: datetime | date | duration) -> int"],
                "The year of a dateTime or a date, or the whole years of a duration.",
            ),
            Operator::Month => doc(
                &["MONTH(x: datetime | date | duration) -> int"],
                "The month of a dateTime or a date, \
                 or the months of a duration beyond its whole years.",
            ),
            Operator::Day => doc(
                &["DAY(x: datetime | date | duration) -> int"],
                "The day of the month of a dateTime or a date, or the whole days of a duration.",
            ),
            Operator::Hours => doc(
                &["HOURS(x: datetime | time | duration) -> int"],
                "The hours of a dateTime, a time, or a duration.",
            ),
            Operator::Minutes => doc(
                &["MINUTES(x: datetime | time | duration) -> int"],
                "The minutes of a dateTime, a time, or a duration.",
            ),
            Operator::Seconds => doc(
                &["SECONDS(x: datetime | time | duration) -> decimal"],
                "The seconds of a dateTime, a time, or a duration, with their fraction.",
            ),
            Operator::TzString => doc(
                &["TZ(x: datetime | date | time) -> string"],
                "The timezone as a string, such as `+01:00` or `Z`, \
                 or the empty string for a value without one.",
            ),
            Operator::Timezone => doc(
                &["TIMEZONE(x: datetime | date | time) -> daytimeduration"],
                "The timezone as a duration. A value without a timezone has none to give.",
            ),
            Operator::Adjust => doc(
                &[
                    "ADJUST(x: datetime | date | time, timezone: daytimeduration) -> \
                     datetime | date | time",
                ],
                "The dateTime, date or time in the timezone that the duration names.",
            ),
            Operator::Rand => doc(
                &["RAND() -> double"],
                "A random double from 0 up to, but not including, 1, \
                 drawn anew for every row.",
            ),
            Operator::Uuid => doc(&["UUID() -> iri"], "A fresh UUID as a `urn:uuid:` IRI."),
            Operator::StrUuid => doc(&["STRUUID() -> string"], "A fresh UUID as a string."),
            Operator::Now => doc(&["NOW() -> datetime"], "The current instant."),
            Operator::Get => doc(
                &[
                    "GET(structure: tuple, index: int) -> any",
                    "GET(structure: map, key: any) -> any",
                ],
                "The element of a tuple at a 0-based index, or the value of a map at a key. \
                 Also written `?t[0]`.",
            ),
            Operator::Length => doc(
                &["LENGTH(structure: tuple | map) -> int"],
                "The number of elements of a tuple, or of pairs of a map.",
            ),
            Operator::Label => doc(
                &["LABEL(structure: tuple | map) -> iri | string"],
                "The label of a tuple or a map, or the empty string if it has none.",
            ),
            Operator::Append => doc(
                &["APPEND(structure: tuple, value: any) -> tuple"],
                "The tuple with the value after its last element. The result has the \
                 label of the tuple.",
            ),
            Operator::Subtuple => doc(
                &[
                    "SUBTUPLE(structure: tuple, start: int) -> tuple",
                    "SUBTUPLE(structure: tuple, start: int, length: int) -> tuple",
                ],
                "The part of the tuple from the 0-based position on: to its end, or the given \
                 number of elements. The result has the label of the tuple. A part that \
                 reaches past the end of the tuple is an error, and so is a negative position \
                 or length.",
            ),
            Operator::Keys => doc(
                &["KEYS(structure: map) -> tuple"],
                "The keys of a map, as a tuple.",
            ),
            Operator::HasKey => doc(
                &["HASKEY(structure: map, key: any) -> bool"],
                "Whether the map holds the key.",
            ),
            Operator::IsTuple => doc(
                &["isTuple(x: any) -> bool"],
                "Whether the value is a tuple.",
            ),
            Operator::IsMap => doc(&["isMap(x: any) -> bool"], "Whether the value is a map."),
            Operator::IsType => doc(
                &["isType(x: any, type) -> bool"],
                "Whether the value is a value of the type, which is written as in a \
                 declaration: a type name, or any other type. The value is checked through \
                 every level of a tuple or a map. A type name is not part of a value, so \
                 for a type name the test checks the type that it stands for: with \
                 `@type city = iri`, `isType(?x, city)` is true for every iri. A value \
                 without a type name has the type name after the test, and a value that has \
                 another type name keeps it.",
            ),
            Operator::AsType => doc(
                &["asType(x: any, type) -> any"],
                "The value itself, with the type name of the type in place of its own. The \
                 type is written as in a declaration. Nothing is tested: the value must be \
                 known to be of the type apart from its type name.",
            ),
            Operator::StrJoin => doc(
                &["STRJOIN(parts: tuple, separator: string) -> string"],
                "The strings of a tuple joined by the separator.",
            ),
            Operator::StrSplit => doc(
                &["STRSPLIT(text: string, separator: string) -> tuple"],
                "The parts of the string between the occurrences of the separator, \
                 as a tuple of strings. An empty separator is an error.",
            ),
        }
    }
}

impl AggregateKind {
    /// Returns the documentation of the aggregate.
    pub fn documentation(&self) -> BuiltinDocumentation {
        match self {
            AggregateKind::Count => doc(
                &["#count(x: any) -> int", "#count() -> int"],
                "The number of distinct values of the group. \
                 `#count()` counts the body's matches, \
                 and `#count(?x per ?y)` the distinct combinations of `?x` and `?y`.",
            ),
            AggregateKind::Min => doc(
                &["#min(x: any) -> any"],
                "The least value of the group, in the order of `<`.",
            ),
            AggregateKind::Max => doc(
                &["#max(x: any) -> any"],
                "The greatest value of the group, in the order of `<`.",
            ),
            AggregateKind::Sum => doc(
                &["#sum(x: number) -> number"],
                "The sum of the distinct values of the group. \
                 `#sum(?x per ?y)` sums a value once per combination of `?x` and `?y`.",
            ),
            AggregateKind::Average => doc(
                &["#avg(x: number) -> number"],
                "The mean of the distinct values of the group: \
                 their sum divided by their count, as `/` divides. \
                 `#avg(?x per ?y)` counts a value once per combination of `?x` and `?y`.",
            ),
            AggregateKind::Tuple => doc(
                &["#tuple(x: any) -> tuple"],
                "The distinct values of the group as a tuple, in ascending order.",
            ),
            AggregateKind::Map => doc(
                &["#map(key: value) -> map"],
                "The key–value pairs of the group as a map. Keys and values may be of any type.",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every signature that is written as a call names the builtin that it documents.
    #[test]
    fn call_signatures_name_their_builtin() {
        for &name in Operator::NAMES {
            let operator = Operator::from_name(name).expect("the names are the operators'");
            for signature in operator.documentation().signatures {
                let Some((called, _)) = signature.split_once('(') else {
                    continue;
                };
                let is_name = !called.is_empty()
                    && called
                        .chars()
                        .all(|character| character.is_ascii_alphanumeric() || character == '_');
                if is_name {
                    assert_eq!(Operator::from_name(called), Some(operator), "{signature}");
                }
            }
        }
    }
}
