//! This module defines data structures that mark spans of text in an input file.
//! The `Span` implementation is inspired by nom_locate. (See <https://github.com/fflorent/nom_locate>)

use core::str;
use std::ops::{Deref, Range};

use line_index::{LineIndex, TextSize};
use nom::{Offset, Slice};

/// The caller must provide a valid, immutable UTF-8 slice for the lifetime `'a`.
unsafe fn str_from_raw_parts<'a>(ptr: *const u8, len: usize) -> &'a str {
    unsafe { str::from_utf8_unchecked(std::slice::from_raw_parts(ptr, len)) }
}

/// Locates a certain character within a file,
/// giving its offset, line and column number
#[derive(Debug, Default, Clone, Copy, Eq)]
pub struct CharacterPosition {
    /// Index of the character in the source file
    pub offset: usize,
    /// Line where the character occurs (starting with 1)
    pub line: u32,
    /// Column where the character occurs (starting with 1)
    pub column: u32,
}

impl CharacterPosition {
    /// Return a zero character range at this position
    pub fn range(&self) -> Range<usize> {
        self.offset..self.offset
    }
}

/// Precomputed index over a source file that converts byte offsets
/// (as stored, for example, in [crate::rule_model::origin::Origin::File])
/// into [CharacterPosition]s, i.e. 1-based line and column numbers.
pub struct SourcePositions {
    line_index: LineIndex,
}

impl std::fmt::Debug for SourcePositions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourcePositions").finish_non_exhaustive()
    }
}

impl SourcePositions {
    /// Build an index over the given source text.
    pub fn new(source: &str) -> Self {
        Self {
            line_index: LineIndex::new(source),
        }
    }

    /// Return the [CharacterPosition] (1-based line and column) of the given byte offset.
    pub fn position(&self, offset: usize) -> CharacterPosition {
        let line_col = self.line_index.line_col(TextSize::new(offset as u32));

        CharacterPosition {
            offset,
            line: line_col.line + 1,
            column: line_col.col + 1,
        }
    }

    /// Return the [CharacterRange] (1-based line and column for both ends)
    /// of the given byte range.
    pub fn range(&self, range: Range<usize>) -> CharacterRange {
        CharacterRange {
            start: self.position(range.start),
            end: self.position(range.end),
        }
    }
}

impl PartialEq for CharacterPosition {
    fn eq(&self, other: &Self) -> bool {
        self.offset == other.offset
    }
}

impl PartialOrd for CharacterPosition {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CharacterPosition {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.offset.cmp(&other.offset)
    }
}

/// Describes a region of text with [CharacterPosition]s
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CharacterRange {
    /// Start position
    pub start: CharacterPosition,
    /// End position
    pub end: CharacterPosition,
}

impl CharacterRange {
    /// Return this information as a [Range].
    pub fn range(&self) -> Range<usize> {
        self.start.offset..self.end.offset
    }
}

impl Ord for CharacterRange {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.start.cmp(&other.start).then(self.end.cmp(&other.end))
    }
}

impl PartialOrd for CharacterRange {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl From<CharacterPosition> for CharacterRange {
    fn from(pos: CharacterPosition) -> Self {
        CharacterRange {
            start: pos,
            end: CharacterPosition {
                offset: pos.offset + 1,
                line: pos.line,
                column: pos.column + 1,
            },
        }
    }
}

/// Maker for a region of text within a string slice
#[derive(Debug, Clone, Copy)]
pub struct Span<'a> {
    allocation_start: *const u8,
    fragment: &'a str,
    line: u32,
}

// SAFETY: Conceptionally, a span is just a slice inside a slice.
unsafe impl Sync for Span<'_> {}
unsafe impl Send for Span<'_> {}

impl<'a> Span<'a> {
    /// Create a span for a particular input with default offset and line values and empty extra data.
    /// You can compute the column through the get_column or get_utf8_column methods.
    ///
    /// offset starts at 0, line starts at 1, and column starts at 1.
    ///
    /// Do not use this constructor in parser functions;
    /// nom and nom_locate assume span offsets are relative to the beginning of the same input.
    /// In these cases, you probably want to use the nom::traits::Slice trait instead.
    pub fn new(inner: &'a str) -> Span<'a> {
        Span {
            allocation_start: inner.as_ptr(),
            fragment: inner,
            line: 1,
        }
    }

    /// Compute the [CharacterRange] for this region of text.
    pub fn range(&self) -> CharacterRange {
        let start = CharacterPosition {
            offset: self.location_offset(),
            line: self.line,
            column: u32::try_from(self.get_utf8_column())
                .expect("cannot convert column number to u32"),
        };

        let end_offset = start.offset + self.fragment.len();
        let end_line = start.line
            + u32::try_from(self.fragment.lines().count().saturating_sub(1))
                .expect("cannot convert line number to u32");
        let end_column = if self.fragment.lines().count() > 1 {
            u32::try_from(
                1 + self
                    .fragment
                    .lines()
                    .last()
                    .expect("there is at least one line")
                    .len(),
            )
            .expect("cannot convert column number to u32")
        } else {
            start.column
                + u32::try_from(self.fragment.len()).expect("cannot convert text range to u32")
        };

        let end = CharacterPosition {
            offset: end_offset,
            line: end_line,
            column: end_column,
        };

        CharacterRange { start, end }
    }

    /// Extend this span up to (excluding) the first character of rest
    pub fn until_rest(&self, rest: &Self) -> Self {
        assert_eq!(self.allocation_start, rest.allocation_start);

        let start = self.location_offset();
        let end = rest.location_offset();
        assert!(end >= start);

        // SAFETY: Both offsets are UTF-8 boundaries, and rest's source covers the range.
        let fragment = unsafe { str_from_raw_parts(rest.allocation_start.add(start), end - start) };

        Self {
            allocation_start: rest.allocation_start,
            fragment,
            line: self.line,
        }
    }

    /// Create a [Span] that encloses the given [Span]s.
    pub fn enclose(first: &Self, second: &Self) -> Self {
        assert_eq!(first.allocation_start, second.allocation_start);

        let start = first.location_offset();
        let end = second.location_offset() + second.fragment.len();

        assert!(end >= start);

        // SAFETY: Both offsets are UTF-8 boundaries, and second's source covers the range.
        let fragment =
            unsafe { str_from_raw_parts(second.allocation_start.add(start), end - start) };

        Self {
            allocation_start: second.allocation_start,
            fragment,
            line: first.line,
        }
    }

    /// Return a [Span] that points to the beginning.
    pub fn beginning(&self) -> Self {
        if self.fragment.is_empty() {
            *self
        } else {
            Self {
                allocation_start: self.allocation_start,
                fragment: &self.fragment[0..1],
                line: self.line,
            }
        }
    }

    /// Return an empty [Span] that points to the beginning.
    pub fn empty(&self) -> Self {
        Self {
            allocation_start: self.allocation_start,
            fragment: &self.fragment[0..0],
            line: self.line,
        }
    }

    fn get_slice_before(&self) -> &str {
        // SAFETY: since the outer slice starts at self.allocation_start
        // everything from there to self.fragment is also a valid slice.
        unsafe { str_from_raw_parts(self.allocation_start, self.location_offset()) }
    }

    /// The offset represents the position of the fragment relatively to the input of the parser. It starts at offset 0.
    pub fn location_offset(&self) -> usize {
        // SAFETY: self.fragment.as_ptr() is greater then or equal to self.allocation start
        // and they are both derived from the same initial slice.
        unsafe { self.fragment.as_ptr().offset_from(self.allocation_start) as usize }
    }

    /// The line number of the fragment relatively to the input of the parser. It starts at line 1.
    pub fn location_line(&self) -> u32 {
        self.line
    }

    /// Return the column index for UTF8 text. Return value is unspecified for non-utf8 text.
    pub fn get_utf8_column(&self) -> usize {
        let slice_before = self.get_slice_before();
        let offset = slice_before.rfind('\n').map(|x| x + 1).unwrap_or(0);
        bytecount::num_chars(&slice_before.as_bytes()[offset..]) + 1
    }

    /// The fragment that is spanned. The fragment represents a part of the input of the parser.
    pub fn fragment(&self) -> &'_ str {
        self.fragment
    }
}

impl std::fmt::Display for Span<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.fragment.fmt(formatter)
    }
}

impl Deref for Span<'_> {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.fragment
    }
}

impl<'a, R> Slice<R> for Span<'a>
where
    &'a str: Slice<R>,
{
    fn slice(&self, range: R) -> Self {
        let next_fragment = self.fragment.slice(range);
        let consumed = &self.fragment[..self.fragment.offset(next_fragment)];
        let line_offset: u32 = consumed
            .bytes()
            .filter(|b| *b == b'\n')
            .count()
            .try_into()
            .expect("line count overflowed u32");

        Span {
            allocation_start: self.allocation_start,
            fragment: next_fragment,
            line: self.line + line_offset,
        }
    }
}

impl nom_greedyerror::Position for Span<'_> {
    fn position(&self) -> usize {
        self.location_offset()
    }
}

impl Offset for Span<'_> {
    fn offset(&self, second: &Self) -> usize {
        assert_eq!(self.allocation_start, second.allocation_start);
        self.fragment.offset(second.fragment)
    }
}

impl<'a> nom::InputIter for Span<'a> {
    type Item = char;
    type Iter = <&'a str as nom::InputIter>::Iter;
    type IterElem = <&'a str as nom::InputIter>::IterElem;

    fn iter_indices(&self) -> Self::Iter {
        self.fragment.iter_indices()
    }

    fn iter_elements(&self) -> Self::IterElem {
        self.fragment.iter_elements()
    }

    fn position<P>(&self, predicate: P) -> Option<usize>
    where
        P: Fn(Self::Item) -> bool,
    {
        self.fragment.position(predicate)
    }

    fn slice_index(&self, count: usize) -> Result<usize, nom::Needed> {
        self.fragment.slice_index(count)
    }
}

impl nom::InputTake for Span<'_> {
    fn take(&self, count: usize) -> Self {
        self.slice(..count)
    }

    fn take_split(&self, count: usize) -> (Self, Self) {
        (self.slice(count..), self.slice(..count))
    }
}

impl nom::InputLength for Span<'_> {
    fn input_len(&self) -> usize {
        self.fragment.input_len()
    }
}

impl nom::FindSubstring<&'_ str> for Span<'_> {
    fn find_substring(&self, substr: &str) -> Option<usize> {
        self.fragment.find_substring(substr)
    }
}

impl<'a> nom::Compare<Span<'a>> for Span<'a> {
    fn compare(&self, t: Span) -> nom::CompareResult {
        self.fragment.compare(t.fragment().as_bytes())
    }

    fn compare_no_case(&self, t: Span) -> nom::CompareResult {
        self.fragment.compare_no_case(t.fragment().as_bytes())
    }
}

impl nom::Compare<&str> for Span<'_> {
    fn compare(&self, t: &str) -> nom::CompareResult {
        self.fragment.compare(t)
    }

    fn compare_no_case(&self, t: &str) -> nom::CompareResult {
        self.fragment.compare_no_case(t)
    }
}

#[cfg(test)]
mod test {
    use super::{SourcePositions, Span};
    use nom::Slice;

    #[test]
    fn combine_utf8_spans() {
        let text = "aβz";
        let first = Span::new(&text[..1]);
        let last = Span::new(text).slice(3..);
        assert_eq!(first.until_rest(&last).fragment(), "aβ");
        assert_eq!(Span::enclose(&first, &last).fragment(), text);
        assert_eq!(last.get_utf8_column(), 3);
    }

    #[test]
    fn source_positions_line_and_column() {
        let source = "abc\nde\n\nf";

        // offsets: a0 b1 c2 \n3 d4 e5 \n6 \n7 f8
        let positions = SourcePositions::new(source);

        // First character of the file: line 1, column 1.
        let a = positions.position(0);
        assert_eq!((a.line, a.column), (1, 1));

        // Third character on the first line.
        let c = positions.position(2);
        assert_eq!((c.line, c.column), (1, 3));

        // First character of the second line.
        let d = positions.position(4);
        assert_eq!((d.line, d.column), (2, 1));

        // The empty third line.
        let empty = positions.position(7);
        assert_eq!((empty.line, empty.column), (3, 1));

        // The single character on the fourth line.
        let f = positions.position(8);
        assert_eq!((f.line, f.column), (4, 1));
        assert_eq!(f.offset, 8);
    }

    #[test]
    fn source_positions_range() {
        let source = "a(1).
        b(?x) :- a(?x).";

        let positions = SourcePositions::new(source);

        // The rule starts right after the newline at offset 6.
        let range = positions.range(6..source.len());
        assert_eq!(range.start.line, 2);
        assert_eq!(range.start.column, 1);
        assert_eq!(range.end.line, 2);
    }
}
