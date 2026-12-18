//! Completion: what may be written at a position, and the suggestions for it.
//!
//! Completion is asked for while a statement is being written, and such a statement does not
//! parse yet. So what may be written at a position is read from the tokens of the statement
//! around it, which a text has whether it parses or not.
//! The predicates, parameters and functions suggested come from the statements that parse.

use nemo::{
    model::{AggregateKind, BaseType, Directive, Operator, Statement, VariableKind},
    parser::{DIRECTIVE_NAMES, FStringPart, Token, TokenKind, tokenize},
    values::{FileFormat, ValueFormat},
};

use crate::{
    document::{Document, each_statement},
    hover,
};

/// What a suggestion is, which an editor shows as its icon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Category {
    /// A predicate.
    Predicate,
    /// A variable.
    Variable,
    /// A parameter, such as `$limit`.
    Parameter,
    /// A builtin, an aggregate, or a function that a `@define` or an `@extern` declares.
    Function,
    /// A directive, or a word that only some positions allow, such as `from`.
    Keyword,
    /// The format of an import or an export, or of one of its columns.
    Format,
    /// The name of an option of an import or an export.
    OptionName,
    /// A type.
    Type,
    /// A module.
    Module,
}

/// The text that a suggestion inserts in place of the typed word.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Insert {
    /// Text as it is.
    Text(String),
    /// A snippet, whose tab stops such as `${1:name}` the editor lets the user fill in turn.
    Snippet(String),
}

/// One suggestion.
#[derive(Debug, Clone)]
pub(crate) struct Suggestion {
    /// The text shown in the list, which the typed word is matched against.
    pub label: String,
    /// What the suggestion is.
    pub category: Category,
    /// A short text shown beside the label, such as a signature.
    pub detail: Option<String>,
    /// The documentation, in Markdown.
    pub documentation: Option<String>,
    /// The text inserted in place of the typed word.
    pub insert: Insert,
    /// The rank of the suggestion's kind at its position: lower ranks are listed first.
    pub rank: u8,
}

/// The suggestions at a position.
#[derive(Debug)]
pub(crate) struct Completion {
    /// The byte offsets at which the typed word starts and ends, which a suggestion replaces.
    pub replaced: (u32, u32),
    /// The suggestions.
    pub suggestions: Vec<Suggestion>,
}

/// Returns the suggestions at a byte offset of a document.
///
/// Snippets are suggested only if `snippets` is set, since not every editor accepts them.
pub(crate) fn complete(document: &Document, offset: u32, snippets: bool) -> Completion {
    let text = document.text();
    let end = offset.min(u32::try_from(text.len()).unwrap_or(u32::MAX));
    let (Some(after), typed) = (text.get(end as usize..), document.prefix(end)) else {
        return Completion {
            replaced: (end, end),
            suggestions: Vec::new(),
        };
    };
    let start = end - u32::try_from(typed.len()).unwrap_or(end);
    let tokens = tokenize(text);
    let parsed = document.symbols().parsed_at(start);
    let suggestions = match Context::at(text, &tokens, (start, end), parsed) {
        Some(context) => {
            let builder = Builder {
                document,
                module: document.symbols().module_at(start),
                context: &context,
                after,
                // Parentheses are inserted only where none follow,
                // and not in the middle of a word.
                calls: snippets
                    && !after
                        .bytes()
                        .next()
                        .is_some_and(|byte| byte == b'(' || is_word(byte)),
            };
            builder.suggest(typed)
        }
        None => Vec::new(),
    };
    Completion {
        replaced: (start, end),
        suggestions,
    }
}

/// What may be written at a position.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Place {
    /// Nothing that completion suggests.
    Nothing,
    /// The start of a statement: a directive, a fact, or a rule.
    Statement,
    /// An atom of a rule's head.
    Head,
    /// A literal of a rule's body or of an import's `where` clause.
    Literal,
    /// The atom after a negation.
    Negated,
    /// A term, inside a rule's head if `head` is set, where aggregates may be written.
    Term { head: bool },
    /// A predicate named in a directive, as after `@output`.
    Predicate,
    /// A word that only this position allows, such as `from` after an import's predicate.
    Keyword(&'static str),
    /// The format of an import or an export.
    Format,
    /// The name of an option of an import, if `reading` is set, or of an export.
    OptionName {
        /// The format, if it is known.
        format: Option<FileFormat>,
        /// Whether the options are those of an import.
        reading: bool,
        /// The options that the directive already gives.
        given: Vec<String>,
    },
    /// The format of a column, in the value of a `format` option.
    ColumnFormat,
    /// A type.
    Type,
    /// The module of a `@use`.
    Module,
}

/// The statement around a position, as tokens.
#[derive(Debug)]
struct Context<'a> {
    /// The document's text.
    text: &'a str,
    /// The tokens of the statement before the typed word.
    before: &'a [Token],
    /// The tokens of the whole statement, as far as they can be told apart from those of the
    /// next one.
    statement: &'a [Token],
    /// The byte offsets at which the typed word starts and ends.
    typed: (u32, u32),
    /// Whether the typed word is inside an expression of a format string, such as `f"{?x}"`.
    embedded: bool,
}

impl<'a> Context<'a> {
    /// Returns the statement around the typed word, which starts and ends at the byte offsets
    /// `typed`, or `None` if the word is inside a comment, a string, a language tag
    /// or another token that is not a word.
    ///
    /// `parsed` says whether the word is inside a statement that parsed.
    fn at(text: &'a str, tokens: &'a [Token], typed: (u32, u32), parsed: bool) -> Option<Self> {
        let (start, end) = typed;
        let tokens = match tokens.split_last() {
            Some((last, rest)) if last.kind == TokenKind::End => rest,
            _ => tokens,
        };
        // The tokens before the typed word.
        let count = tokens.partition_point(|token| token.span.end <= start);

        // The token that holds the typed word, unless the word is empty and the token only
        // follows it.
        let mut embedded = false;
        let holder = tokens
            .get(count)
            .filter(|token| token.span.start < start || (token.span.start == start && start < end));
        if let Some(token) = holder {
            match &token.kind {
                TokenKind::Ident
                | TokenKind::Variable(_)
                | TokenKind::At
                | TokenKind::Hash
                | TokenKind::Error
                    if token.span.start == start => {}
                TokenKind::FString(parts) if expression_at(parts, start) => embedded = true,
                _ => return None,
            }
        }
        let previous = count.checked_sub(1).map(|index| &tokens[index]);
        if !embedded {
            let gap = previous.map_or(0, |token| token.span.end);
            if in_comment(&text[gap as usize..start as usize]) {
                return None;
            }
            if let Some(previous) = previous {
                // An unterminated block comment becomes an error token over its `/*`,
                // and the rest of the text is the comment.
                let unterminated =
                    previous.kind == TokenKind::Error && word(text, previous) == "/*";
                // A word that directly follows a string with an `@` is its language tag.
                let tag = matches!(previous.kind, TokenKind::String(_))
                    && previous.span.end == start
                    && text[start as usize..].starts_with('@');
                if unterminated || tag {
                    return None;
                }
            }
        }

        // A statement starts after a `.`, and after the braces of a `@module` block.
        let mut first = 0;
        let mut open = 0usize;
        for (index, token) in tokens[..count].iter().enumerate() {
            match token.kind {
                TokenKind::Dot => {
                    first = index + 1;
                    open = 0;
                }
                TokenKind::BraceOpen
                    if index == first + 2 && word(text, &tokens[first]) == "@module" =>
                {
                    first = index + 1;
                    open = 0;
                }
                TokenKind::BraceClose if open == 0 => first = index + 1,
                TokenKind::ParenOpen
                | TokenKind::BraceOpen
                | TokenKind::BracketOpen
                | TokenKind::AttributeOpen => open += 1,
                TokenKind::ParenClose | TokenKind::BraceClose | TokenKind::BracketClose => {
                    open = open.saturating_sub(1);
                }
                _ => {}
            }
        }

        let last = if parsed {
            // A statement that parsed ends with the next `.`.
            tokens[count..]
                .iter()
                .position(|token| token.kind == TokenKind::Dot)
                .map_or(tokens.len(), |dot| count + dot + 1)
        } else {
            unparsed_end(text, tokens, first, count, start)
        };

        Some(Self {
            text,
            before: &tokens[first..count],
            statement: &tokens[first..last],
            typed,
            embedded,
        })
    }

    /// Returns the source text of a token.
    fn word(&self, token: &Token) -> &'a str {
        word(self.text, token)
    }

    /// Returns whether a word that starts at `offset` is the typed word.
    ///
    /// Nothing is typed if the typed word is empty, even if a word starts at the position.
    fn is_typed(&self, offset: u32) -> bool {
        let (start, end) = self.typed;
        offset == start && start < end
    }

    /// Returns whether a token is the name `name`.
    fn is(&self, token: &Token, name: &str) -> bool {
        token.kind == TokenKind::Ident && self.word(token) == name
    }

    /// Returns the variables of the given kinds that the statement names, as they are written,
    /// in the order in which they first appear, without the typed word.
    fn variables(&self, kinds: &[VariableKind]) -> Vec<&'a str> {
        let mut found: Vec<&str> = Vec::new();
        for token in self.statement {
            if let TokenKind::Variable(kind) = token.kind
                && kinds.contains(&kind)
                && !self.is_typed(token.span.start)
            {
                let name = self.word(token);
                if !found.contains(&name) {
                    found.push(name);
                }
            }
        }
        found
    }

    /// Returns what may be written at the position.
    fn place(&self) -> Place {
        if self.embedded {
            return Place::Term { head: false };
        }
        match self.before.split_first() {
            None => Place::Statement,
            Some((first, rest)) if first.kind == TokenKind::At => {
                self.directive(&self.word(first)[1..], rest)
            }
            Some(_) => self.rule(self.before),
        }
    }

    /// Returns what may be written in a fact or a rule, after `before`, its tokens up to the
    /// position.
    fn rule(&self, mut before: &[Token]) -> Place {
        // Attributes, as in `#[name("…")]`, may come before a rule's head.
        while before
            .first()
            .is_some_and(|token| token.kind == TokenKind::AttributeOpen)
        {
            match closing(before) {
                Some(close) => before = &before[close + 1..],
                None => return Place::Nothing,
            }
            if before.is_empty() {
                return Place::Head;
            }
        }
        match position(before, |token| token.kind == TokenKind::ArrowLeft) {
            Some(arrow) => self.literals(&before[arrow + 1..], false),
            None => self.literals(before, true),
        }
    }

    /// Returns what may be written after `before`, the tokens of a list of literals up to the
    /// position: those of a rule's head if `head` is set, and those of a body otherwise.
    fn literals(&self, before: &[Token], head: bool) -> Place {
        let next = if head { Place::Head } else { Place::Literal };
        if depth(before) > 0 {
            return Place::Term { head };
        }
        let Some(last) = before.last() else {
            return next;
        };
        match &last.kind {
            TokenKind::Comma => next,
            TokenKind::Tilde if !head => Place::Negated,
            // `not` negates the literal that it starts.
            TokenKind::Ident
                if !head
                    && matches!(self.word(last), "not" | "NOT")
                    && (before.len() == 1 || before[before.len() - 2].kind == TokenKind::Comma) =>
            {
                Place::Negated
            }
            kind if infix(kind) => Place::Term { head },
            _ => Place::Nothing,
        }
    }

    /// Returns what may be written in a directive, after `after`, its tokens between the
    /// directive's name and the position.
    fn directive(&self, name: &str, after: &[Token]) -> Place {
        match name {
            "output" => match after.last().map(|token| &token.kind) {
                None | Some(TokenKind::Comma) => Place::Predicate,
                _ => Place::Nothing,
            },
            "import" => self.specification(after, true),
            "export" => self.specification(after, false),
            "declare" | "input" if after.is_empty() => Place::Predicate,
            "declare" | "input" | "extern" => types(after),
            // The type of a `@type` comes after its `=`.
            "type" => match position(after, |token| token.kind == TokenKind::Equal) {
                Some(equal) if equal + 1 == after.len() => Place::Type,
                Some(equal) => types(&after[equal + 1..]),
                None => Place::Nothing,
            },
            "parameter" => match position(after, |token| token.kind == TokenKind::Equal) {
                Some(equal) => expression(&after[equal + 1..]),
                None => types(after),
            },
            "define" => match position(after, |token| token.kind == TokenKind::Equal) {
                Some(equal) => expression(&after[equal + 1..]),
                None => Place::Nothing,
            },
            "use" => self.module_use(after),
            _ => Place::Nothing,
        }
    }

    /// Returns what may be written in an import, if `reading` is set, or in an export,
    /// after `after`, its tokens between `@import` or `@export` and the position.
    fn specification(&self, after: &[Token], reading: bool) -> Place {
        if after.is_empty() {
            return Place::Predicate;
        }
        let connective = if reading { "from" } else { "to" };
        let Some(at) = position(after, |token| self.is(token, connective)) else {
            // An import may name its columns in parentheses before the connective.
            return match depth(after) {
                0 => Place::Keyword(connective),
                _ => Place::Nothing,
            };
        };
        let Some((format, rest)) = after[at + 1..].split_first() else {
            return Place::Format;
        };
        let format = FileFormat::from_name(self.word(format));
        let rest = match rest.split_first() {
            Some((brace, inside)) if brace.kind == TokenKind::BraceOpen => match closing(rest) {
                Some(close) => &rest[close + 1..],
                None => return self.options(inside, format, reading),
            },
            _ => rest,
        };
        // After the options come an import's guards and its `where` clause.
        if reading && let Some(at) = position(rest, |token| self.is(token, "where")) {
            return self.literals(&rest[at + 1..], false);
        }
        match rest.last() {
            None if reading => Place::Keyword("where"),
            None => Place::Nothing,
            Some(_) => expression(rest),
        }
    }

    /// Returns what may be written inside the braces of an import's or export's options,
    /// after `inside`, the tokens there up to the position.
    fn options(&self, inside: &[Token], format: Option<FileFormat>, reading: bool) -> Place {
        let pair = position_last(inside, |token| token.kind == TokenKind::Comma)
            .map_or(inside, |comma| &inside[comma + 1..]);
        let Some(colon) = position(pair, |token| token.kind == TokenKind::Colon) else {
            if !pair.is_empty() {
                return Place::Nothing;
            }
            let given = top_level(inside)
                .filter(|(index, _)| {
                    inside
                        .get(index + 1)
                        .is_some_and(|next| next.kind == TokenKind::Colon)
                })
                .map(|(_, name)| self.word(name).to_owned())
                .collect();
            return Place::OptionName {
                format,
                reading,
                given,
            };
        };
        let value = &pair[colon + 1..];
        let columns = colon > 0 && self.is(&pair[colon - 1], "format");
        match value.last().map(|token| &token.kind) {
            None | Some(TokenKind::ParenOpen | TokenKind::Comma) if columns => Place::ColumnFormat,
            _ => expression(value),
        }
    }

    /// Returns what may be written in a `@use`, after `after`, its tokens between `@use` and
    /// the position.
    fn module_use(&self, after: &[Token]) -> Place {
        let Some(last) = after.last() else {
            return Place::Module;
        };
        let Some(open) = position(after, |token| token.kind == TokenKind::BraceOpen) else {
            return match last.kind {
                TokenKind::Ident if !self.is(last, "as") => Place::Keyword("as"),
                _ => Place::Nothing,
            };
        };
        if closing(&after[open..]).is_some() {
            return match last.kind {
                TokenKind::BraceClose => Place::Keyword("as"),
                _ => Place::Nothing,
            };
        }
        // Inside the bindings: an input's binding names a predicate,
        // and a parameter's binding gives a value.
        let inside = &after[open + 1..];
        let pair = position_last(inside, |token| token.kind == TokenKind::Comma)
            .map_or(inside, |comma| &inside[comma + 1..]);
        match position(pair, |token| token.kind == TokenKind::Colon) {
            Some(colon) if matches!(pair[0].kind, TokenKind::Variable(VariableKind::Global)) => {
                expression(&pair[colon + 1..])
            }
            Some(colon) if colon + 1 == pair.len() => Place::Predicate,
            _ => Place::Nothing,
        }
    }
}

/// Returns the index after the last token of a statement that did not parse,
/// which starts with the token at index `first` and holds the typed word at `start`,
/// after the tokens before index `count`.
///
/// Such a statement may be missing its `.`, and then the next `.` ends the statement after
/// it. So the statement also ends before a token that starts a line no more indented than
/// the statement's first token, as the next statement does in a text laid out as usual.
fn unparsed_end(text: &str, tokens: &[Token], first: usize, count: usize, start: u32) -> usize {
    let indent = column(
        text,
        tokens
            .get(first)
            .map_or(start, |token| token.span.start)
            .min(start),
    );
    for (index, token) in tokens.iter().enumerate().skip(count) {
        let gap = index
            .checked_sub(1)
            .map_or(0, |previous| tokens[previous].span.end);
        let starts_line = text[gap as usize..token.span.start as usize].contains('\n');
        if starts_line && column(text, token.span.start) <= indent {
            return index;
        }
        if token.kind == TokenKind::Dot {
            return index + 1;
        }
    }
    tokens.len()
}

/// Builds the suggestions at a position.
struct Builder<'a> {
    /// The document.
    document: &'a Document,
    /// The `@module` blocks around the position, outermost first.
    module: &'a [String],
    /// The statement around the position.
    context: &'a Context<'a>,
    /// The text after the position.
    after: &'a str,
    /// Whether a call is inserted with its parentheses, as a snippet.
    calls: bool,
}

impl Builder<'_> {
    /// Returns the suggestions for the typed word.
    ///
    /// The marker that a word starts with decides what it can be:
    /// a word that starts with `$`, for example, can only be a parameter.
    fn suggest(&self, typed: &str) -> Vec<Suggestion> {
        let place = self.context.place();
        let terms = matches!(place, Place::Literal | Place::Term { .. });
        match typed.chars().next() {
            Some('@') if place == Place::Statement => self.directives(0),
            Some('?') if terms => self.variables(&[VariableKind::Universal], 0),
            Some('!') if place == (Place::Term { head: true }) => {
                self.variables(&[VariableKind::Existential], 0)
            }
            Some('$') if terms => self.parameters(0),
            Some('#') if place == (Place::Term { head: true }) => self.aggregates(0),
            Some('@' | '?' | '!' | '$' | '#') => Vec::new(),
            _ => self.at(place),
        }
    }

    /// Returns the suggestions for a word without a marker at a place.
    fn at(&self, place: Place) -> Vec<Suggestion> {
        match place {
            Place::Nothing => Vec::new(),
            Place::Statement => [self.predicates(true, 0), self.directives(1)].concat(),
            Place::Head | Place::Negated => self.predicates(true, 0),
            Place::Literal => [
                self.predicates(true, 0),
                self.variables(&[VariableKind::Universal], 1),
                self.parameters(2),
                self.functions(3),
                self.builtins(4),
            ]
            .concat(),
            Place::Term { head } => {
                let mut kinds = vec![VariableKind::Universal];
                if head {
                    kinds.push(VariableKind::Existential);
                }
                let aggregates = if head { self.aggregates(2) } else { Vec::new() };
                [
                    self.variables(&kinds, 0),
                    self.parameters(1),
                    aggregates,
                    self.functions(3),
                    self.builtins(4),
                ]
                .concat()
            }
            Place::Predicate => self.predicates(false, 0),
            Place::Keyword(word) => vec![plain(word, Category::Keyword, None, 0)],
            Place::Format => FileFormat::ALL
                .iter()
                .map(|format| plain(format.name(), Category::Format, None, 0))
                .collect(),
            Place::OptionName {
                format,
                reading,
                given,
            } => self.options(format, reading, &given),
            Place::ColumnFormat => ValueFormat::ALL
                .iter()
                .map(|format| plain(format.name(), Category::Format, None, 0))
                .collect(),
            Place::Type => {
                let mut types: Vec<Suggestion> = BaseType::ALL
                    .iter()
                    .map(|datatype| plain(datatype.name(), Category::Type, None, 0))
                    .collect();
                types.extend(
                    self.document
                        .type_names_in(self.module)
                        .into_iter()
                        .map(|name| plain(name, Category::Type, Some("@type"), 0)),
                );
                types
            }
            Place::Module => self
                .document
                .symbols()
                .blocks_in(self.module)
                .map(|name| plain(name, Category::Module, Some("@module"), 0))
                .collect(),
        }
    }

    /// Returns the predicates of the module,
    /// inserted as atoms with their arguments if `atoms` is set.
    fn predicates(&self, atoms: bool, rank: u8) -> Vec<Suggestion> {
        let symbols = self.document.symbols();
        symbols
            .predicates(self.module)
            .into_iter()
            // A predicate that is only the typed word is not suggested.
            .filter(|(occurrence, _)| {
                symbols
                    .occurrences(&occurrence.name, self.module)
                    .any(|other| !self.context.is_typed(other.span.start))
            })
            .map(|(occurrence, arity)| {
                let name = occurrence.name.as_str();
                let insert = if atoms {
                    // A declaration names the arguments.
                    let declared = self
                        .document
                        .documentation(self.module, name)
                        .and_then(|documentation| arguments(&documentation.signature));
                    let arguments = declared.unwrap_or_else(|| vec![None; arity.unwrap_or(1)]);
                    self.call(name, &arguments)
                } else {
                    Insert::Text(name.to_owned())
                };
                let signature = hover::signature(self.document, occurrence);
                let detail = if signature == name {
                    arity.map(|arity| format!("{arity} argument{}", plural(arity)))
                } else {
                    Some(signature)
                };
                Suggestion {
                    label: name.to_owned(),
                    category: Category::Predicate,
                    detail,
                    documentation: Some(hover::about(self.document, name, self.module)),
                    insert,
                    rank,
                }
            })
            .collect()
    }

    /// Returns the variables of the given kinds that the statement names.
    fn variables(&self, kinds: &[VariableKind], rank: u8) -> Vec<Suggestion> {
        self.context
            .variables(kinds)
            .into_iter()
            .map(|name| plain(name, Category::Variable, None, rank))
            .collect()
    }

    /// Returns the parameters that the module declares, and those that the statement names.
    fn parameters(&self, rank: u8) -> Vec<Suggestion> {
        let mut found: Vec<(String, Option<String>)> = Vec::new();
        each_statement(self.document.statements(), &mut |statement, module| {
            if module == self.module
                && let Statement::Directive(Directive::Parameter(parameter)) = statement
            {
                let declaration = parameter.to_string();
                let detail = declaration.trim_end_matches(" .").to_owned();
                found.push((parameter.variable.to_string(), Some(detail)));
            }
        });
        for name in self.context.variables(&[VariableKind::Global]) {
            if !found.iter().any(|(declared, _)| declared == name) {
                found.push((name.to_owned(), None));
            }
        }
        found
            .into_iter()
            .map(|(name, detail)| Suggestion {
                insert: Insert::Text(name.clone()),
                label: name,
                category: Category::Parameter,
                detail,
                documentation: None,
                rank,
            })
            .collect()
    }

    /// Returns the functions that the module's `@define`s and `@extern`s declare.
    fn functions(&self, rank: u8) -> Vec<Suggestion> {
        let mut found = Vec::new();
        each_statement(self.document.statements(), &mut |statement, module| {
            if module != self.module {
                return;
            }
            let (name, arguments, detail) = match statement {
                Statement::Directive(Directive::Define(define)) => {
                    let arguments: Vec<String> = define
                        .parameters
                        .iter()
                        .map(|parameter| parameter.name.clone())
                        .collect();
                    let parameters: Vec<String> =
                        define.parameters.iter().map(ToString::to_string).collect();
                    let detail = format!("{}({})", define.name, parameters.join(", "));
                    (define.name.to_string(), arguments, detail)
                }
                Statement::Directive(Directive::Extern(external)) => {
                    let arguments: Vec<String> = external
                        .parameters
                        .iter()
                        .map(ToString::to_string)
                        .collect();
                    let detail = format!(
                        "{}({}) -> {}",
                        external.name,
                        arguments.join(", "),
                        external.result
                    );
                    (external.name.to_string(), arguments, detail)
                }
                _ => return,
            };
            let arguments: Vec<Option<&str>> =
                arguments.iter().map(|name| Some(name.as_str())).collect();
            found.push(Suggestion {
                insert: self.call(&name, &arguments),
                label: name,
                category: Category::Function,
                detail: Some(detail),
                documentation: None,
                rank,
            });
        });
        found
    }

    /// Returns the builtins.
    fn builtins(&self, rank: u8) -> Vec<Suggestion> {
        Operator::NAMES
            .iter()
            .filter_map(|&name| {
                let operator = Operator::from_name(name)?;
                // A builtin named in camel case is suggested by that name,
                // and not again in upper case.
                if operator.name() != name && operator.name().eq_ignore_ascii_case(name) {
                    return None;
                }
                let documentation = operator.documentation();
                let first = documentation.signatures.first().copied();
                let arguments = first.and_then(arguments).unwrap_or_else(|| vec![None]);
                Some(Suggestion {
                    label: name.to_owned(),
                    category: Category::Function,
                    detail: first.map(str::to_owned),
                    documentation: Some(hover::builtin(&documentation)),
                    insert: self.call(name, &arguments),
                    rank,
                })
            })
            .collect()
    }

    /// Returns the aggregates.
    fn aggregates(&self, rank: u8) -> Vec<Suggestion> {
        AggregateKind::ALL
            .iter()
            .map(|kind| {
                let label = format!("#{}", kind.name());
                let documentation = kind.documentation();
                Suggestion {
                    insert: self.call(&label, &[None]),
                    label,
                    category: Category::Function,
                    detail: documentation
                        .signatures
                        .first()
                        .map(|first| (*first).to_owned()),
                    documentation: Some(hover::builtin(&documentation)),
                    rank,
                }
            })
            .collect()
    }

    /// Returns the directives, each with what it is for.
    fn directives(&self, rank: u8) -> Vec<Suggestion> {
        DIRECTIVE_NAMES
            .iter()
            .map(|name| {
                let label = format!("@{name}");
                Suggestion {
                    insert: Insert::Text(label.clone()),
                    label,
                    category: Category::Keyword,
                    detail: purpose(name).map(str::to_owned),
                    documentation: None,
                    rank,
                }
            })
            .collect()
    }

    /// Returns the options of an import, if `reading` is set, or of an export in a format,
    /// or in any format if it is not known, except those `given` already.
    fn options(
        &self,
        format: Option<FileFormat>,
        reading: bool,
        given: &[String],
    ) -> Vec<Suggestion> {
        let mut names: Vec<&str> = Vec::new();
        let formats = match format {
            Some(format) => vec![format],
            None => FileFormat::ALL.to_vec(),
        };
        for format in formats {
            for name in format.option_names(reading) {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        // The `:` after the name is inserted with it, unless it is written already.
        let separated = self.after.trim_start().starts_with(':');
        names
            .into_iter()
            .filter(|name| !given.iter().any(|given| given == name))
            .map(|name| Suggestion {
                label: name.to_owned(),
                category: Category::OptionName,
                detail: None,
                documentation: None,
                insert: Insert::Text(if separated {
                    name.to_owned()
                } else {
                    format!("{name}: ")
                }),
                rank: 0,
            })
            .collect()
    }

    /// Returns the insertion of a call of `name`: a snippet with a tab stop for each of the
    /// `arguments`, which holds the argument's name if it has one,
    /// or the name alone where no call is inserted.
    fn call(&self, name: &str, arguments: &[Option<&str>]) -> Insert {
        if !self.calls {
            return Insert::Text(name.to_owned());
        }
        let stops: Vec<String> = arguments
            .iter()
            .enumerate()
            .map(|(index, argument)| match argument {
                Some(argument) => format!("${{{}:{}}}", index + 1, escape(argument)),
                None => format!("${{{}}}", index + 1),
            })
            .collect();
        Insert::Snippet(format!("{}({})", escape(name), stops.join(", ")))
    }
}

/// Returns a suggestion that inserts its label.
fn plain(label: &str, category: Category, detail: Option<&str>, rank: u8) -> Suggestion {
    Suggestion {
        label: label.to_owned(),
        category,
        detail: detail.map(str::to_owned),
        documentation: None,
        insert: Insert::Text(label.to_owned()),
        rank,
    }
}

/// Returns what a directive is for, as the list of suggestions shows it.
fn purpose(name: &str) -> Option<&'static str> {
    Some(match name {
        "base" => "sets the IRI that bare names are relative to",
        "prefix" => "declares a prefix for names",
        "import" => "reads a predicate's facts from a file or an endpoint",
        "export" => "writes a predicate's facts to a file",
        "input" => "declares a predicate whose facts come from outside the file",
        "output" => "lists the predicates that the file makes available",
        "declare" => "declares the column types of a predicate",
        "type" => "gives a name to a type",
        "parameter" => "declares a parameter, with an optional type and default value",
        "use" => "uses a module",
        "module" => "defines a module inside this file",
        "define" => "defines a function by an expression",
        "extern" => "declares a function defined outside the program",
        _ => return None,
    })
}

/// Returns the arguments of a signature such as `CONTAINS(text: string, part: string) -> bool`
/// or `person(name: string, int)`, each with its name if it has one,
/// or `None` if the signature has no parentheses.
///
/// A trailing `…`, which repeats the argument before it, is left out.
fn arguments(signature: &str) -> Option<Vec<Option<&str>>> {
    let open = signature.find('(')?;
    let mut depth = 0usize;
    let mut close = None;
    for (index, byte) in signature.bytes().enumerate().skip(open) {
        match byte {
            b'(' | b'{' | b'[' => depth += 1,
            b')' | b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    close = Some(index);
                    break;
                }
            }
            _ => {}
        }
    }
    let inside = &signature[open + 1..close?];

    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut from = 0;
    for (index, byte) in inside.bytes().enumerate() {
        match byte {
            b'(' | b'{' | b'[' => depth += 1,
            b')' | b'}' | b']' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(&inside[from..index]);
                from = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&inside[from..]);

    Some(
        parts
            .into_iter()
            .map(str::trim)
            .filter(|part| !part.is_empty() && *part != "…")
            .map(|part| {
                part.split_once(':')
                    .map(|(name, _)| name.trim())
                    .filter(|name| name.bytes().all(is_word) && !name.is_empty())
            })
            .collect(),
    )
}

/// Returns text with the characters that a snippet gives a meaning escaped.
fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if matches!(character, '$' | '}' | '\\') {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// Returns what may be written after `before`, the tokens of an expression up to the
/// position.
fn expression(before: &[Token]) -> Place {
    if depth(before) > 0 {
        return Place::Term { head: false };
    }
    match before.last() {
        None => Place::Term { head: false },
        Some(last) if infix(&last.kind) => Place::Term { head: false },
        Some(_) => Place::Nothing,
    }
}

/// Returns whether a type may be written after `before`, the tokens of a declaration up to the
/// position.
fn types(before: &[Token]) -> Place {
    match before.last().map(|token| &token.kind) {
        Some(TokenKind::ParenOpen | TokenKind::Bar | TokenKind::ArrowRight | TokenKind::Colon) => {
            Place::Type
        }
        // In a map type, a field's name comes after the `,`.
        Some(TokenKind::Comma) if innermost(before) == Some(&TokenKind::ParenOpen) => Place::Type,
        _ => Place::Nothing,
    }
}

/// Returns whether a token is an operator that stands between two terms, such as `=` or `+`.
fn infix(kind: &TokenKind) -> bool {
    matches!(
        kind,
        TokenKind::Equal
            | TokenKind::Unequal
            | TokenKind::ValueEqual
            | TokenKind::ValueUnequal
            | TokenKind::Less
            | TokenKind::LessEq
            | TokenKind::Greater
            | TokenKind::GreaterEq
            | TokenKind::Plus
            | TokenKind::Minus
            | TokenKind::Star
            | TokenKind::Slash
    )
}

/// Returns by how much a token changes the depth of brackets: one more for an opening bracket,
/// and one less for a closing one.
fn nesting(kind: &TokenKind) -> isize {
    match kind {
        TokenKind::ParenOpen
        | TokenKind::BraceOpen
        | TokenKind::BracketOpen
        | TokenKind::AttributeOpen => 1,
        TokenKind::ParenClose | TokenKind::BraceClose | TokenKind::BracketClose => -1,
        _ => 0,
    }
}

/// Returns the number of brackets that the tokens open and do not close.
fn depth(tokens: &[Token]) -> usize {
    let mut depth = 0isize;
    for token in tokens {
        depth = (depth + nesting(&token.kind)).max(0);
    }
    depth.unsigned_abs()
}

/// Returns the kind of the innermost bracket that the tokens open and do not close.
fn innermost(tokens: &[Token]) -> Option<&TokenKind> {
    let mut open = Vec::new();
    for token in tokens {
        match nesting(&token.kind) {
            1 => open.push(&token.kind),
            -1 => {
                open.pop();
            }
            _ => {}
        }
    }
    open.pop()
}

/// Returns the index of the bracket that closes the one that the first token opens,
/// or `None` if the tokens do not close it.
fn closing(tokens: &[Token]) -> Option<usize> {
    let mut depth = 0isize;
    for (index, token) in tokens.iter().enumerate() {
        depth += nesting(&token.kind);
        if depth == 0 {
            return Some(index);
        }
    }
    None
}

/// Returns the tokens that are not inside brackets, with their indices.
///
/// An opening bracket is outside the brackets it opens.
fn top_level(tokens: &[Token]) -> impl Iterator<Item = (usize, &Token)> {
    let mut depth = 0isize;
    tokens.iter().enumerate().filter(move |(_, token)| {
        let change = nesting(&token.kind);
        let outside = depth == 0 && change >= 0;
        depth = (depth + change).max(0);
        outside
    })
}

/// Returns the index of the first token outside brackets that `matches` holds for.
fn position(tokens: &[Token], matches: impl Fn(&Token) -> bool) -> Option<usize> {
    top_level(tokens)
        .find(|(_, token)| matches(token))
        .map(|(index, _)| index)
}

/// Returns the index of the last token outside brackets that `matches` holds for.
fn position_last(tokens: &[Token], matches: impl Fn(&Token) -> bool) -> Option<usize> {
    top_level(tokens)
        .filter(|(_, token)| matches(token))
        .last()
        .map(|(index, _)| index)
}

/// Returns the source text of a token.
fn word<'a>(text: &'a str, token: &Token) -> &'a str {
    &text[token.span.start as usize..token.span.end as usize]
}

/// Returns whether an offset is inside an embedded expression of a format string.
fn expression_at(parts: &[FStringPart], offset: u32) -> bool {
    parts.iter().any(|part| {
        matches!(part, FStringPart::Expression(span) if span.start <= offset && offset <= span.end)
    })
}

/// Returns whether the end of `gap`, a text between two tokens, is inside a comment.
///
/// Such a text holds only whitespace and comments.
fn in_comment(gap: &str) -> bool {
    let mut rest = gap;
    while let Some(found) = rest.find(['%', '/']) {
        let after = &rest[found + 1..];
        if rest[found..].starts_with('%') {
            match after.find('\n') {
                Some(newline) => rest = &after[newline..],
                None => return true,
            }
        } else if let Some(body) = after.strip_prefix('*') {
            match body.find("*/") {
                Some(close) => rest = &body[close + 2..],
                None => return true,
            }
        } else {
            rest = after;
        }
    }
    false
}

/// Returns the column of a byte offset, counted in bytes from the start of its line.
fn column(text: &str, offset: u32) -> usize {
    let offset = offset as usize;
    offset - text[..offset].rfind('\n').map_or(0, |newline| newline + 1)
}

/// Returns whether a byte can be part of a word, such as a name.
fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Returns the plural `s` of a count, or nothing.
fn plural(count: usize) -> &'static str {
    if count == 1 { "" } else { "s" }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns the suggestions at the `‸` in `source`, which is removed first,
    /// with snippets if `snippets` is set.
    fn complete_at(source: &str, snippets: bool) -> Completion {
        let offset = source.find('‸').expect("the source marks the position");
        let document = Document::new(source.replacen('‸', "", 1), None, &[]);
        complete(&document, u32::try_from(offset).expect("small"), snippets)
    }

    /// Returns the labels of the suggestions at the `‸` in `source`.
    fn labels(source: &str) -> Vec<String> {
        complete_at(source, true)
            .suggestions
            .into_iter()
            .map(|suggestion| suggestion.label)
            .collect()
    }

    /// Returns the suggestion with the given label at the `‸` in `source`.
    fn suggestion(source: &str, label: &str, snippets: bool) -> Suggestion {
        complete_at(source, snippets)
            .suggestions
            .into_iter()
            .find(|suggestion| suggestion.label == label)
            .unwrap_or_else(|| panic!("`{label}` is suggested in {source:?}"))
    }

    /// A rule that is still being written offers its variables,
    /// but not those of the statement after it.
    #[test]
    fn a_rule_being_written_offers_its_variables() {
        let source = "edge(1, 2) .\nreach(?x, ?z) :- edge(?x, ?y), edge(?‸";
        assert_eq!(labels(source), ["?x", "?z", "?y"]);
        let source = "reach(?x, ?z) :- edge(?x, ?‸\nother(?a) :- edge(?a, 1) .\n";
        assert_eq!(labels(source), ["?x", "?z"]);
        // A rule that parses offers the variables after the position too,
        // however its lines are laid out.
        assert_eq!(labels("p(?‸x) :-\nq(?x, ?y) .\n"), ["?x", "?y"]);
    }

    /// The suggestion replaces the typed word with its marker.
    #[test]
    fn the_typed_word_is_replaced_with_its_marker() {
        let source = "p(?x) :- q(?‸";
        let at = u32::try_from(source.rfind('?').expect("a marker")).expect("small");
        assert_eq!(complete_at(source, true).replaced, (at, at + 1));
        let replaced = complete_at("@imp‸", true).replaced;
        assert_eq!(replaced, (0, 4));
    }

    /// What is offered depends on where in a statement the position is.
    #[test]
    fn the_position_decides_what_is_offered() {
        let start = labels("edge(1, 2) .\n‸");
        assert!(start.contains(&"edge".to_owned()), "{start:?}");
        assert!(start.contains(&"@import".to_owned()), "{start:?}");
        assert!(!start.contains(&"CONCAT".to_owned()), "{start:?}");
        // A name right after the position is not being typed, so it is offered too.
        let before = labels("‸reach(?x) :- edge(?x) .\n");
        assert!(before.contains(&"reach".to_owned()), "{before:?}");

        let argument = labels("edge(1, 2) .\nreach(?x) :- edge(?x, ‸");
        assert!(argument.contains(&"?x".to_owned()), "{argument:?}");
        assert!(argument.contains(&"CONCAT".to_owned()), "{argument:?}");
        assert!(!argument.contains(&"edge".to_owned()), "{argument:?}");
        assert!(!argument.contains(&"@import".to_owned()), "{argument:?}");

        // In a body, the predicates come before the builtins.
        let source = "edge(1, 2) .\nreach(?x) :- ‸";
        let edge = suggestion(source, "edge", true);
        let concat = suggestion(source, "CONCAT", true);
        assert!(edge.rank < concat.rank);

        assert_eq!(labels("edge(1, 2) .\n@output ‸"), ["edge"]);
        assert!(labels("edge(1, 2) .\nreach(?x) :- edge(?x, 1) ‸").is_empty());
        assert!(labels("p(?x) :- @‸").is_empty());
    }

    /// Aggregates are offered in a rule's head only.
    #[test]
    fn aggregates_belong_to_heads() {
        assert!(labels("p(#‸").contains(&"#sum".to_owned()));
        assert!(labels("q(1) .\np(?x) :- q(#‸").is_empty());
    }

    /// The parameters are those that `@parameter`s declare, wherever they are used.
    #[test]
    fn parameters_come_from_their_declarations() {
        let source = "@parameter $limit = 3 .\np(?x) :- q(?x), ?x < $‸";
        let limit = suggestion(source, "$limit", true);
        assert_eq!(limit.detail.as_deref(), Some("@parameter $limit = 3"));
    }

    /// Nothing is offered inside comments, strings, IRIs and language tags.
    #[test]
    fn comments_strings_and_language_tags_hold_no_suggestions() {
        for source in [
            "% see @‸",
            "/* ‸ */ p(1) .",
            "p(\"a ?‸\") .",
            "p(\"hallo\"@‸) .",
            "p(<https://example.org/a?‸>) .",
        ] {
            assert!(labels(source).is_empty(), "{source:?}");
        }
    }

    /// An import offers its connective, the formats, the options of its format that it does
    /// not give yet, the formats of columns, and its `where` clause.
    #[test]
    fn an_import_is_completed_step_by_step() {
        assert_eq!(labels("@import p ‸"), ["from"]);
        assert_eq!(labels("@export p ‸"), ["to"]);
        assert!(labels("@import p from ‸").contains(&"csv".to_owned()));

        let csv = labels("@import p from csv { ‸ } .");
        assert!(csv.contains(&"resource".to_owned()), "{csv:?}");
        assert!(!csv.contains(&"endpoint".to_owned()), "{csv:?}");
        let dsv = labels("@import p from dsv { resource: \"a\", ‸ } .");
        assert!(dsv.contains(&"delimiter".to_owned()), "{dsv:?}");
        assert!(
            !dsv.contains(&"resource".to_owned()),
            "given already: {dsv:?}"
        );
        let resource = suggestion("@import p from csv { ‸ } .", "resource", true);
        assert_eq!(resource.insert, Insert::Text(String::from("resource: ")));

        let columns = labels("@import p from csv { format: (int, ‸) } .");
        assert!(columns.contains(&"string".to_owned()), "{columns:?}");

        assert_eq!(
            labels("@import p from csv { resource: \"a\" } ‸"),
            ["where"]
        );
        let bindings = labels("edge(1, 2) .\n@import p from csv { resource: \"a\" } where ‸");
        assert!(bindings.contains(&"edge".to_owned()), "{bindings:?}");
    }

    /// A predicate in an atom's place is inserted with a tab stop for each argument,
    /// named as its declaration names it, unless parentheses follow or the editor takes no
    /// snippets.
    #[test]
    fn a_predicate_is_inserted_with_its_arguments() {
        let declared =
            "@declare person(name: string, age: int) .\nperson(\"a\", 1) .\nadult(?p) :- ‸";
        assert_eq!(
            suggestion(declared, "person", true).insert,
            Insert::Snippet(String::from("person(${1:name}, ${2:age})"))
        );
        assert_eq!(
            suggestion(declared, "person", false).insert,
            Insert::Text(String::from("person"))
        );
        assert_eq!(
            suggestion("edge(1, 2) .\np(?x) :- ‸", "edge", true).insert,
            Insert::Snippet(String::from("edge(${1}, ${2})"))
        );
        assert_eq!(
            suggestion("edge(1, 2) .\np(?x) :- ‸(?x, 1) .", "edge", true).insert,
            Insert::Text(String::from("edge"))
        );
    }

    /// Builtins and defined functions are inserted as calls, with the names of their
    /// arguments.
    #[test]
    fn functions_are_inserted_as_calls() {
        let source = "@define twice(?x) = ?x * 2 .\np(?y) :- q(?y), ?z = ‸";
        assert_eq!(
            suggestion(source, "CONTAINS", true).insert,
            Insert::Snippet(String::from("CONTAINS(${1:text}, ${2:part})"))
        );
        assert_eq!(
            suggestion(source, "twice", true).insert,
            Insert::Snippet(String::from("twice(${1:x})"))
        );
    }

    /// Declarations offer the base types and the type names of the `@type`s around them,
    /// a `@type` offers them after its `=`, and `@use` offers the file's modules.
    #[test]
    fn declarations_offer_types_and_uses_offer_modules() {
        let types = labels("@type point = (double, double) .\n@declare p(at: ‸");
        assert!(types.contains(&"int".to_owned()), "{types:?}");
        assert!(types.contains(&"point".to_owned()), "{types:?}");

        let source = "@type point = (int, int) .\n@type segment = ‸";
        assert!(labels(source).contains(&"point".to_owned()));
        let source = "@type point = (int, int) .\n@type segment = (point, ‸";
        assert!(labels(source).contains(&"point".to_owned()));
        assert!(labels("@type ‸").is_empty());

        // A type name belongs to the block that defines it.
        let source = "@module lib {\n    @type point = (int, int) .\n    @declare p(‸int) .\n}\n";
        assert!(labels(source).contains(&"point".to_owned()));
        let source = "@module lib {\n    @type point = (int, int) .\n}\n@declare p(‸int) .\n";
        assert!(!labels(source).contains(&"point".to_owned()));

        let source = "@module lib {\n    @output p .\n    p(1) .\n}\n@use ‸";
        assert_eq!(labels(source), ["lib"]);
    }

    /// Inside a `@module` block, a statement starts with the block's predicates or a directive.
    #[test]
    fn a_block_offers_its_own_predicates() {
        let inside = labels("edge(1, 2) .\n@module m {\n    p(1) .\n    ‸\n}\n");
        assert!(inside.contains(&"p".to_owned()), "{inside:?}");
        assert!(inside.contains(&"@output".to_owned()), "{inside:?}");
        assert!(!inside.contains(&"edge".to_owned()), "{inside:?}");
    }

    /// The arguments of a signature are found with their names, if they have them.
    #[test]
    fn arguments_are_read_from_signatures() {
        assert_eq!(
            arguments("CONCAT(text: string, …) -> string"),
            Some(vec![Some("text")])
        );
        assert_eq!(
            arguments("p(pair: (int, int), {a: int})"),
            Some(vec![Some("pair"), None])
        );
        assert_eq!(arguments("p"), None);
    }
}
