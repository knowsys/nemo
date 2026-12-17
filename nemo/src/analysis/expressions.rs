//! The evaluation of ground terms, and the compilation of expressions into stack programs.
//!
//! Both read what a program's names, parameters and blank nodes stand for through a
//! [TermResolver], and need no tables or dictionary:
//! the constants of a stack program are values, not dictionary codes.

use std::collections::{BTreeSet, HashMap};

use nemo_physical::{
    diagnostics::Diagnostic,
    function::{EvaluationContext, OpCode, StackProgram, TestedType, UnprovedCast},
    value::{DataValue, DomainSet, MapValue, ReferencedTypes, TupleValue, ValueDomain},
};

use crate::{
    diagnostics::{TranslationError, TypeError},
    model::{
        Aggregate, Identifier, Operation, Operator, Span, Term, TermKind, TypeExpression, Variable,
        VariableKind, Walk,
    },
    values::TypeSyntax,
};

use self::BuiltinForm::{Counted, Fixed, Folded, Optional, Typed};

/// A rule column, which is a variable or, for a variable that an assignment binds,
/// the assignment's computed column.
///
/// In a compiled rule, the variables are numbered in the order in which the positive body
/// atoms first bind them.
pub(crate) type VariableId = usize;

/// Returns the position of a rule column among some rule columns,
/// and appends the column first if it is not among them.
pub(crate) fn position_or_append(columns: &mut Vec<VariableId>, column: VariableId) -> usize {
    match columns.iter().position(|&existing| existing == column) {
        Some(position) => position,
        None => {
            columns.push(column);
            columns.len() - 1
        }
    }
}

/// Returns the column that stands for the result of the `index`-th aggregate of a head
/// expression while the expression is compiled.
///
/// The compilation of the rule replaces it by the result's position in a row of the
/// aggregation's output.
/// These columns count down from the largest id, so they never meet a rule column.
pub(crate) fn aggregate_result(index: usize) -> VariableId {
    VariableId::MAX - index
}

/// What the terms of a program stand for, beyond their own text:
/// the absolute names of its identifiers, the values of its parameters and blank nodes,
/// the types that its `@type` definitions declare, and the context in which its expressions
/// are evaluated.
pub(crate) trait TermResolver {
    /// Returns the absolute name that an identifier stands for.
    ///
    /// Fails for a prefix that is not declared, and for a module-qualified name if the
    /// resolver reads none, with a diagnostic at `span`.
    fn resolve(&self, identifier: &Identifier, span: Option<Span>) -> Result<String, Diagnostic>;

    /// Returns the value of the parameter `$name`.
    ///
    /// Fails for a parameter without a value, with a diagnostic at `span`.
    fn parameter(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic>;

    /// Returns the value that the blank node `_:label` stands for.
    ///
    /// Every occurrence of a label in the program stands for the same value.
    fn blank_node(&self, label: &str) -> DataValue;

    /// Returns the types that the `@type` definitions declare, by resolved label.
    fn referenced_types(&self) -> &ReferencedTypes;

    /// Returns the type that a type expression in a term describes,
    /// with the definitions of the type names in it.
    ///
    /// Fails for a type name that no `@type` defines, with a diagnostic at `span`.
    fn tested_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<TestedType, Diagnostic>;

    /// Returns the context in which ground expressions are evaluated,
    /// which gives functions such as `NOW()` their values.
    fn context(&self) -> EvaluationContext;
}

/// Returns whether a term, or another part of a program, calls a
/// [nondeterministic](crate::model::Operator::is_nondeterministic) function anywhere inside,
/// so that two evaluations of it may disagree.
pub(crate) fn is_volatile(part: &impl Walk) -> bool {
    part.any_term(|term| {
        matches!(&term.kind, TermKind::Operation(operation) if operation.operator.is_nondeterministic())
    })
}

/// Returns the one value that a ground term stands for,
/// or `None` if the term calls a nondeterministic function,
/// so that it stands for a value of its own in each row.
///
/// Fails as [evaluate] does.
pub(crate) fn constant_value(
    resolver: &dyn TermResolver,
    term: &Term,
) -> Result<Option<DataValue>, Diagnostic> {
    if is_volatile(term) {
        return Ok(None);
    }

    evaluate(resolver, term).map(Some)
}

/// Evaluates a ground term into a value.
///
/// Fails for a term that is not ground, for a constant that is not valid,
/// and for an expression whose evaluation fails.
pub(crate) fn evaluate(resolver: &dyn TermResolver, term: &Term) -> Result<DataValue, Diagnostic> {
    match &term.kind {
        TermKind::Constant(name) => Ok(DataValue::iri(resolver.resolve(name, term.span)?)),
        TermKind::String(value) => Ok(DataValue::string(value.as_str())),
        TermKind::LanguageString { text, language } => {
            DataValue::language_string(text.as_str(), language).ok_or_else(|| {
                TranslationError::InvalidLanguageTag {
                    language: language.clone(),
                }
                .at(term.span)
            })
        }
        TermKind::Boolean(value) => Ok(DataValue::boolean(*value)),
        TermKind::Number(value) => Ok(DataValue::from(value.clone())),
        TermKind::RdfLiteral { lexical, datatype } => {
            let resolved = resolver.resolve(datatype, term.span)?;
            DataValue::typed_literal(&resolved, lexical).ok_or_else(|| {
                TranslationError::InvalidLiteral {
                    literal: lexical.clone(),
                    datatype: datatype.to_string(),
                }
                .at(term.span)
            })
        }
        TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
            resolver.parameter(&variable.name, term.span)
        }
        TermKind::Variable(_) => Err(TranslationError::NotGround.at(term.span)),
        TermKind::BlankNode(label) => Ok(resolver.blank_node(label)),
        TermKind::Tuple(elements) => Ok(DataValue::tuple(TupleValue::new(elements_of(
            resolver, elements,
        )?))),

        // A function term is a labeled tuple: `point(1, 2)` names the shape of its
        // elements by position. Named arguments belong to atoms,
        // whose declaration resolves them.
        TermKind::Function {
            name,
            arguments,
            labels,
        } => {
            if labels.is_some() {
                return Err(TranslationError::LabeledTupleNamedFields.at(term.span));
            }

            let label = resolver.resolve(name, term.span)?;
            Ok(DataValue::tuple(TupleValue::labeled(
                label,
                elements_of(resolver, arguments)?,
            )))
        }
        TermKind::Map { label, pairs } => {
            let mut entries = Vec::with_capacity(pairs.len());
            for (key, value) in pairs {
                entries.push((evaluate(resolver, key)?, evaluate(resolver, value)?));
            }

            if let Some(position) = first_repeat(entries.iter().map(|(key, _)| key)) {
                return Err(duplicate_key(&pairs[position].0, term.span));
            }

            let map = match label {
                None => MapValue::new(entries),
                Some(name) => MapValue::labeled(resolver.resolve(name, term.span)?, entries),
            };
            Ok(DataValue::map(map.expect("a map of distinct keys builds")))
        }
        TermKind::Operation(operation) => {
            // A ground expression is evaluated here.
            let mut builder = StackProgramBuilder::default();
            builder.operation(resolver, VariableScope::Ground, operation)?;
            let program = builder.finish(term.span)?;
            if let Some(cast) = program
                .unproved_casts(&[], resolver.referenced_types())
                .first()
            {
                return Err(cast_not_shown(cast, resolver.referenced_types()).at(term.span));
            }

            let mut stack = Vec::with_capacity(program.stack_bound());
            match program
                .evaluate(resolver.context(), &mut stack, &[])
                .as_result()
            {
                Ok(value) => Ok(value.to_owned()),
                Err(error) => {
                    let problem = TranslationError::ConstantExpressionErrors.diagnostic();
                    Err(match term.span {
                        Some(span) => problem.with_label(span, error.to_string()),
                        None => problem.with_note(error.to_string()),
                    })
                }
            }
        }
        TermKind::Aggregate(aggregate) => {
            Err(TranslationError::AggregateOutsideHead.at(aggregate.span))
        }
        TermKind::Type(_) => Err(TranslationError::TypeAsValue.at(term.span)),
    }
}

/// Returns the problem of an `asType` call whose value is not shown to lie in its type.
pub(crate) fn cast_not_shown(cast: &UnprovedCast, referenced: &ReferencedTypes) -> TypeError {
    TypeError::CastNotShown {
        value: TypeSyntax::within(&cast.value, referenced).to_string(),
        target: TypeSyntax::within(&cast.target, referenced).to_string(),
    }
}

/// Evaluates the ground terms that a structured value is built from.
fn elements_of(resolver: &dyn TermResolver, terms: &[Term]) -> Result<Vec<DataValue>, Diagnostic> {
    terms.iter().map(|term| evaluate(resolver, term)).collect()
}

/// Returns the error for the first ground key of a map that repeats an earlier one,
/// labeled at the repetition, or `None` if no ground key repeats.
///
/// Keys that call a nondeterministic function are not compared,
/// since two evaluations of them may disagree.
fn repeated_key(
    resolver: &dyn TermResolver,
    pairs: &[(Term, Term)],
    span: Option<Span>,
) -> Option<Diagnostic> {
    let known: Vec<(&Term, DataValue)> = pairs
        .iter()
        .filter(|(key, _)| key.is_ground())
        .filter_map(|(key, _)| Some((key, constant_value(resolver, key).ok()??)))
        .collect();
    let position = first_repeat(known.iter().map(|(_, value)| value))?;
    Some(duplicate_key(known[position].0, span))
}

/// Returns the position of the first value that equals an earlier one.
fn first_repeat<'v>(values: impl IntoIterator<Item = &'v DataValue>) -> Option<usize> {
    let mut seen = BTreeSet::new();
    values.into_iter().position(|value| !seen.insert(value))
}

/// Returns the error for a map key written again, labeled at the repetition.
fn duplicate_key(key: &Term, span: Option<Span>) -> Diagnostic {
    TranslationError::DuplicateMapKey {
        key: key.to_string(),
    }
    .at(key.span.or(span))
}

/// Returns the diagnostic of a builtin applied to more arguments than a program
/// can pass.
fn too_many_arguments(operator: Operator, span: Option<Span>) -> Diagnostic {
    TranslationError::TooManyArguments {
        operator: operator.name().to_owned(),
    }
    .at(span)
}

/// Returns the diagnostic of a builtin applied to the wrong number of arguments.
///
/// `expected` names the accepted counts with their noun, such as `1 argument`.
fn argument_count(
    operator: Operator,
    expected: &str,
    found: usize,
    span: Option<Span>,
) -> Diagnostic {
    TranslationError::ArgumentCount {
        operator: operator.name().to_owned(),
        expected: expected.to_owned(),
        found,
    }
    .at(span)
}

/// Returns a count of arguments with its noun, such as `1 argument` or `2 or 3 arguments`.
///
/// `last` is the count that the noun agrees with.
fn arguments_noun(count: &str, last: usize) -> String {
    if last == 1 {
        format!("{count} argument")
    } else {
        format!("{count} arguments")
    }
}

/// The variables that a compiled expression may read.
#[derive(Clone, Copy)]
pub(crate) enum VariableScope<'s> {
    /// A rule body or head, where variables resolve to the rule columns of bound variables.
    Rule(&'s HashMap<String, VariableId>),
    /// A ground context, such as a fact, where no variable may appear.
    Ground,
    /// An expression around aggregates in the head, like [Rule](Self::Rule),
    /// where an aggregate equal to the `k`-th listed one is read as the column
    /// [aggregate_result]`(k)`.
    AggregateHead(&'s HashMap<String, VariableId>, &'s [&'s Aggregate]),
    /// The value of a directive's option,
    /// where variables read the values of the guard bindings as constants.
    Bindings(&'s HashMap<String, DataValue>),
}

/// How a builtin accepts its arguments,
/// and the instructions that apply it once the arguments are on the stack.
enum BuiltinForm {
    /// A fixed number of arguments, followed by the instructions.
    Fixed(usize, &'static [OpCode]),
    /// The given number of arguments, or one more as an option,
    /// with the instruction for each count.
    Optional(usize, OpCode, OpCode),
    /// At least one argument, combined pairwise by one instruction,
    /// as in the named forms of the infix operators.
    ///
    /// A single argument gets the other instructions instead.
    Folded(OpCode, &'static [OpCode]),
    /// At least the given number of arguments,
    /// with an instruction that contains the number of arguments.
    Counted(usize, fn(u16) -> OpCode),
    /// A value and a type, with an instruction that contains the index of the type.
    Typed(fn(u16) -> OpCode),
}

/// Returns how a builtin accepts its arguments.
fn builtin_form(operator: Operator) -> BuiltinForm {
    match operator {
        Operator::Equal => Fixed(2, &[OpCode::Same]),
        Operator::Unequal => Fixed(2, &[OpCode::Same, OpCode::Not]),
        Operator::ValueEqual => Fixed(2, &[OpCode::Equal]),
        Operator::ValueUnequal => Fixed(2, &[OpCode::Equal, OpCode::Not]),
        Operator::Greater => Fixed(2, &[OpCode::Greater]),
        Operator::GreaterEq => Fixed(2, &[OpCode::GreaterOrEqual]),
        Operator::Less => Fixed(2, &[OpCode::Less]),
        Operator::LessEq => Fixed(2, &[OpCode::LessOrEqual]),
        // A single number is its own sum and product,
        // and the maximum of one operand passes a number and rejects anything else.
        Operator::Add => Folded(OpCode::Add, &[OpCode::Maximum(1)]),
        Operator::Subtract => Fixed(2, &[OpCode::Subtract]),
        Operator::Multiply => Folded(OpCode::Multiply, &[OpCode::Maximum(1)]),
        Operator::Divide => Fixed(2, &[OpCode::Divide]),
        Operator::Negate => Fixed(1, &[OpCode::Negate]),
        Operator::Abs => Fixed(1, &[OpCode::Absolute]),
        Operator::Str => Fixed(1, &[OpCode::Lexical]),
        // The conjunction and the disjunction of one operand are its
        // effective boolean value, which negating twice gives.
        Operator::And => Folded(OpCode::And, &[OpCode::Not, OpCode::Not]),
        Operator::Or => Folded(OpCode::Or, &[OpCode::Not, OpCode::Not]),
        Operator::Not => Fixed(1, &[OpCode::Not]),
        Operator::IsIri => Fixed(1, const { &[in_domain(ValueDomain::Iri)] }),
        Operator::IsNumeric => Fixed(1, &[OpCode::InDomains(DomainSet::NUMERIC)]),
        Operator::StringLength => Fixed(1, &[OpCode::StringLength]),
        Operator::UpperCase => Fixed(1, &[OpCode::UpperCase]),
        Operator::LowerCase => Fixed(1, &[OpCode::LowerCase]),
        Operator::Contains => Fixed(2, &[OpCode::Contains]),
        Operator::StartsWith => Fixed(2, &[OpCode::StartsWith]),
        Operator::EndsWith => Fixed(2, &[OpCode::EndsWith]),
        Operator::IsString => Fixed(1, const { &[in_domain(ValueDomain::String)] }),
        Operator::IsInteger => Fixed(1, const { &[in_domain(ValueDomain::Integer)] }),
        Operator::IsFloat => Fixed(1, const { &[in_domain(ValueDomain::Float)] }),
        Operator::IsDouble => Fixed(1, const { &[in_domain(ValueDomain::Double)] }),
        Operator::IsNull => Fixed(1, const { &[in_domain(ValueDomain::Null)] }),
        // Integers are decimals, as in the declared type `decimal`.
        Operator::IsDecimal => Fixed(1, &[OpCode::InDomains(DomainSet::EXACT)]),
        Operator::IsBoolean => Fixed(1, const { &[in_domain(ValueDomain::Boolean)] }),
        Operator::IsLangString => Fixed(1, const { &[in_domain(ValueDomain::LanguageString)] }),
        Operator::IsDateTime => Fixed(1, const { &[in_domain(ValueDomain::DateTime)] }),
        Operator::IsDate => Fixed(1, const { &[in_domain(ValueDomain::Date)] }),
        Operator::IsTime => Fixed(1, const { &[in_domain(ValueDomain::Time)] }),
        Operator::IsDuration => Fixed(1, &[OpCode::InDomains(DomainSet::DURATION)]),
        Operator::IsDayTimeDuration => {
            Fixed(1, const { &[in_domain(ValueDomain::DayTimeDuration)] })
        }
        Operator::IsYearMonthDuration => {
            Fixed(1, const { &[in_domain(ValueDomain::YearMonthDuration)] })
        }
        Operator::Datatype => Fixed(1, &[OpCode::Datatype]),
        Operator::FullStr => Fixed(1, &[OpCode::TermSyntax]),
        Operator::Lang => Fixed(1, &[OpCode::Language]),
        Operator::CastInt => Fixed(1, &[OpCode::CastInteger]),
        Operator::CastFloat => Fixed(1, &[OpCode::CastFloat]),
        Operator::CastDouble => Fixed(1, &[OpCode::CastDouble]),
        Operator::CastIri => Fixed(1, &[OpCode::CastIri]),
        Operator::CastDateTime => Fixed(1, &[OpCode::CastDateTime]),
        Operator::CastDate => Fixed(1, &[OpCode::CastDate]),
        Operator::CastTime => Fixed(1, &[OpCode::CastTime]),
        Operator::CastDuration => Fixed(1, &[OpCode::CastDuration]),
        Operator::CastDayTimeDuration => Fixed(1, &[OpCode::CastDayTimeDuration]),
        Operator::CastYearMonthDuration => Fixed(1, &[OpCode::CastYearMonthDuration]),
        Operator::Round => Fixed(1, &[OpCode::Round]),
        Operator::Sin => Fixed(1, &[OpCode::Sine]),
        Operator::Sqrt => Fixed(1, &[OpCode::SquareRoot]),
        Operator::Cos => Fixed(1, &[OpCode::Cosine]),
        Operator::Tan => Fixed(1, &[OpCode::Tangent]),
        Operator::Ceil => Fixed(1, &[OpCode::Ceiling]),
        Operator::Floor => Fixed(1, &[OpCode::Floor]),
        Operator::StrRev => Fixed(1, &[OpCode::Reverse]),
        Operator::Trim => Fixed(1, &[OpCode::Trim]),
        Operator::TrimStart => Fixed(1, &[OpCode::TrimStart]),
        Operator::TrimEnd => Fixed(1, &[OpCode::TrimEnd]),
        Operator::UriEncode => Fixed(1, &[OpCode::UriEncode]),
        Operator::UriDecode => Fixed(1, &[OpCode::UriDecode]),
        Operator::Md5 => Fixed(1, &[OpCode::Md5]),
        Operator::Sha1 => Fixed(1, &[OpCode::Sha1]),
        Operator::Sha256 => Fixed(1, &[OpCode::Sha256]),
        Operator::Sha384 => Fixed(1, &[OpCode::Sha384]),
        Operator::Sha512 => Fixed(1, &[OpCode::Sha512]),
        Operator::Year => Fixed(1, &[OpCode::Year]),
        Operator::Month => Fixed(1, &[OpCode::Month]),
        Operator::Day => Fixed(1, &[OpCode::Day]),
        Operator::Hours => Fixed(1, &[OpCode::Hours]),
        Operator::Minutes => Fixed(1, &[OpCode::Minutes]),
        Operator::Seconds => Fixed(1, &[OpCode::Seconds]),
        Operator::TzString => Fixed(1, &[OpCode::TimezoneString]),
        Operator::Timezone => Fixed(1, &[OpCode::TimezoneDuration]),
        Operator::Adjust => Fixed(2, &[OpCode::Adjust]),
        Operator::StrLang => Fixed(2, &[OpCode::StringLanguage]),
        Operator::LangMatches => Fixed(2, &[OpCode::LanguageMatches]),
        Operator::StrDt => Fixed(2, &[OpCode::TypedLiteral]),
        Operator::Pow => Fixed(2, &[OpCode::Power]),
        Operator::Log => Fixed(2, &[OpCode::Logarithm]),
        Operator::Rem => Fixed(2, &[OpCode::Remainder]),
        Operator::BitShl => Fixed(2, &[OpCode::ShiftLeft]),
        Operator::BitShr => Fixed(2, &[OpCode::ShiftRight]),
        Operator::Compare => Fixed(2, &[OpCode::Compare]),
        Operator::Levenshtein => Fixed(2, &[OpCode::Levenshtein]),
        Operator::StrBefore => Fixed(2, &[OpCode::StringBefore]),
        Operator::StrAfter => Fixed(2, &[OpCode::StringAfter]),
        Operator::Rand => Fixed(0, &[OpCode::Random]),
        Operator::Uuid => Fixed(0, &[OpCode::UuidIri]),
        Operator::StrUuid => Fixed(0, &[OpCode::UuidString]),
        Operator::Now => Fixed(0, &[OpCode::Now]),
        Operator::Get => Fixed(2, &[OpCode::Get]),
        Operator::Length => Fixed(1, &[OpCode::Length]),
        Operator::Label => Fixed(1, &[OpCode::Label]),
        Operator::Append => Fixed(2, &[OpCode::Append]),
        Operator::Subtuple => Optional(2, OpCode::Subtuple, OpCode::SubtupleWith),
        Operator::Keys => Fixed(1, &[OpCode::Keys]),
        Operator::HasKey => Fixed(2, &[OpCode::HasKey]),
        Operator::IsTuple => Fixed(1, const { &[in_domain(ValueDomain::Tuple)] }),
        Operator::IsMap => Fixed(1, const { &[in_domain(ValueDomain::Map)] }),
        Operator::IsType => Typed(OpCode::InType),
        Operator::AsType => Typed(OpCode::AsType),
        Operator::StrJoin => Fixed(2, &[OpCode::JoinStrings]),
        Operator::StrSplit => Fixed(2, &[OpCode::SplitString]),
        Operator::BitAnd => Counted(1, OpCode::BitAnd),
        Operator::BitOr => Counted(1, OpCode::BitOr),
        Operator::BitXor => Counted(1, OpCode::BitXor),
        Operator::Luka => Counted(1, OpCode::Lukasiewicz),
        Operator::Substr => Optional(2, OpCode::Substring, OpCode::SubstringWith),
        Operator::Regex => Optional(
            2,
            OpCode::Matches { flags: false },
            OpCode::Matches { flags: true },
        ),
        Operator::Replace => Optional(
            3,
            OpCode::Replace { flags: false },
            OpCode::Replace { flags: true },
        ),
        Operator::Concat => Counted(0, OpCode::Concat),
        Operator::Max => Counted(1, OpCode::Maximum),
        Operator::Min => Counted(1, OpCode::Minimum),
    }
}

/// Returns the instruction testing whether a value is of the given domain.
///
/// The table calls it in `const` blocks,
/// since a function call does not become a static slice by itself.
const fn in_domain(domain: ValueDomain) -> OpCode {
    OpCode::InDomains(DomainSet::of(domain))
}

/// The builder of a stack program from a term or an operation,
/// which emits the instructions in postorder.
#[derive(Default)]
pub(crate) struct StackProgramBuilder {
    /// The instructions emitted so far.
    pub(crate) operations: Vec<OpCode>,
    /// The constants collected so far.
    pub(crate) constants: Vec<DataValue>,
    /// The columns that feed the program, in input order.
    pub(crate) inputs: Vec<VariableId>,
    /// The types that the instructions refer to.
    types: Vec<TestedType>,
    /// Whether the constants or the inputs outgrew what an instruction addresses.
    ///
    /// [finish](Self::finish) then returns an error for the expression.
    overflow: bool,
}

impl StackProgramBuilder {
    /// Emits a constant.
    fn push(&mut self, value: DataValue) {
        let index = self.constants.len();
        self.constants.push(value);
        let operand = self.operand(index);
        self.operations.push(OpCode::Constant(operand));
    }

    /// Returns an operand index as an instruction stores it.
    ///
    /// An index beyond the limit sets [overflow](Self::overflow) and is replaced by the
    /// largest operand, so that the expression is an error before its program can run.
    fn operand(&mut self, index: usize) -> u16 {
        u16::try_from(index).unwrap_or_else(|_| {
            self.overflow = true;
            u16::MAX
        })
    }

    /// Emits a read of the input for column `id`, which is added to the inputs on first use.
    fn input(&mut self, id: VariableId) {
        let input = position_or_append(&mut self.inputs, id);
        let operand = self.operand(input);
        self.operations.push(OpCode::Input(operand));
    }

    /// Emits the instruction that builds a structure of `size` elements.
    ///
    /// Fails for a structure too large for an instruction.
    fn structure(
        &mut self,
        make: fn(u16) -> OpCode,
        size: usize,
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        let size = u16::try_from(size).map_err(|_| TranslationError::StructureTooLarge.at(span))?;
        self.operations.push(make(size));
        Ok(())
    }

    /// Emits the instructions of one term.
    pub(crate) fn term(
        &mut self,
        resolver: &dyn TermResolver,
        scope: VariableScope<'_>,
        term: &Term,
    ) -> Result<(), Diagnostic> {
        match &term.kind {
            TermKind::Variable(variable) => self.variable(resolver, scope, variable, term.span),
            TermKind::Operation(operation) => self.operation(resolver, scope, operation),
            TermKind::Aggregate(aggregate) => match scope {
                VariableScope::AggregateHead(_, aggregates) => {
                    let index = aggregates
                        .iter()
                        .position(|&listed| listed == aggregate)
                        .expect("the scope lists every aggregate of the head expression");
                    self.input(aggregate_result(index));
                    Ok(())
                }
                _ => Err(TranslationError::AggregateOutsideHead.at(aggregate.span)),
            },
            TermKind::Tuple(_) | TermKind::Map { .. } | TermKind::Function { .. } => {
                self.structured(resolver, scope, term)
            }
            _ => {
                self.push(evaluate(resolver, term)?);
                Ok(())
            }
        }
    }

    /// Emits the instructions of a variable.
    ///
    /// A parameter is read as a constant, a rule variable as an input,
    /// and a guard variable as the value that it is bound to.
    fn variable(
        &mut self,
        resolver: &dyn TermResolver,
        scope: VariableScope<'_>,
        variable: &Variable,
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        match variable.kind {
            VariableKind::Global => {
                self.push(resolver.parameter(&variable.name, span)?);
                Ok(())
            }
            VariableKind::Universal => match scope {
                VariableScope::Bindings(bindings) => {
                    let Some(value) = bindings.get(&variable.name) else {
                        return Err(TranslationError::GuardUnbound {
                            name: variable.name.clone(),
                        }
                        .at(span)
                        .with_hint(format!(
                            "assign it after the options, as `, ?{} = \"…\"`",
                            variable.name
                        )));
                    };

                    self.push(value.clone());
                    Ok(())
                }
                VariableScope::Rule(names) | VariableScope::AggregateHead(names, _) => {
                    // The operation fixpoint ran first,
                    // so a variable that is still unbound here cannot be bound at all.
                    let Some(&id) = names.get(&variable.name) else {
                        return Err(TranslationError::UnsafeVariable {
                            role: String::from("variable"),
                            variable: variable.name.clone(),
                        }
                        .at(span));
                    };

                    self.input(id);
                    Ok(())
                }
                VariableScope::Ground => Err(TranslationError::NotGround.at(span)),
            },
            VariableKind::Anonymous => Err(TranslationError::AnonymousAsValue.at(span)),
            VariableKind::Existential => Err(TranslationError::Unsupported {
                what: String::from("an existential variable in an expression"),
            }
            .at(span)),
        }
    }

    /// Emits the instructions of a structured term.
    ///
    /// A ground term becomes the constant that it evaluates to.
    /// A term that is not ground, or that calls a nondeterministic function such as `RAND()`,
    /// is built per row.
    fn structured(
        &mut self,
        resolver: &dyn TermResolver,
        scope: VariableScope<'_>,
        term: &Term,
    ) -> Result<(), Diagnostic> {
        if let Ok(Some(value)) = constant_value(resolver, term) {
            self.push(value);
            return Ok(());
        }

        match &term.kind {
            TermKind::Tuple(elements) => {
                for element in elements {
                    self.term(resolver, scope, element)?;
                }

                self.structure(OpCode::Tuple, elements.len(), term.span)
            }
            TermKind::Function {
                name,
                arguments,
                labels,
            } => {
                if labels.is_some() {
                    return Err(TranslationError::LabeledTupleNamedFields.at(term.span));
                }

                // A function term is a labeled tuple, and its label is
                // pushed before its elements.
                let label = resolver.resolve(name, term.span)?;
                self.push(DataValue::iri(label));
                for argument in arguments {
                    self.term(resolver, scope, argument)?;
                }

                self.structure(OpCode::LabeledTuple, arguments.len(), term.span)
            }
            TermKind::Map { label, pairs } => {
                // The keys that are already known are checked now, as for a ground map.
                if let Some(problem) = repeated_key(resolver, pairs, term.span) {
                    return Err(problem);
                }

                // A labeled map's label is pushed before its entries.
                if let Some(name) = label {
                    let label = resolver.resolve(name, term.span)?;
                    self.push(DataValue::iri(label));
                }

                for (key, value) in pairs {
                    self.term(resolver, scope, key)?;
                    self.term(resolver, scope, value)?;
                }

                let code: fn(u16) -> OpCode = match label {
                    None => OpCode::Map,
                    Some(_) => OpCode::LabeledMap,
                };
                self.structure(code, pairs.len(), term.span)
            }
            _ => unreachable!("only tuples, maps, and function terms are structured"),
        }
    }

    /// Emits the instructions of one operation:
    /// those of its arguments, then the operator's, as [builtin_form] gives them.
    ///
    /// Fails for a wrong number of arguments.
    pub(crate) fn operation(
        &mut self,
        resolver: &dyn TermResolver,
        scope: VariableScope<'_>,
        operation: &Operation,
    ) -> Result<(), Diagnostic> {
        let arguments = &operation.arguments;
        let operator = operation.operator;
        let span = operation.span;
        match builtin_form(operator) {
            Fixed(count, code) => {
                if arguments.len() != count {
                    return Err(argument_count(
                        operator,
                        &arguments_noun(&count.to_string(), count),
                        arguments.len(),
                        span,
                    ));
                }

                self.arguments(resolver, scope, arguments)?;
                self.operations.extend_from_slice(code);
            }
            Optional(count, without, with) => {
                let code = match arguments.len() {
                    found if found == count => without,
                    found if found == count + 1 => with,
                    found => {
                        return Err(argument_count(
                            operator,
                            &arguments_noun(&format!("{count} or {}", count + 1), count + 1),
                            found,
                            span,
                        ));
                    }
                };
                self.arguments(resolver, scope, arguments)?;
                self.operations.push(code);
            }
            Folded(code, single) => {
                let Some((first, rest)) = arguments.split_first() else {
                    return Err(argument_count(operator, "at least 1 argument", 0, span));
                };

                self.term(resolver, scope, first)?;
                if rest.is_empty() {
                    self.operations.extend_from_slice(single);
                }

                for argument in rest {
                    self.term(resolver, scope, argument)?;
                    self.operations.push(code);
                }
            }
            Counted(least, make) => {
                let count = u16::try_from(arguments.len())
                    .map_err(|_| too_many_arguments(operator, span))?;
                if arguments.len() < least {
                    return Err(argument_count(
                        operator,
                        &arguments_noun(&format!("at least {least}"), least),
                        arguments.len(),
                        span,
                    ));
                }

                self.arguments(resolver, scope, arguments)?;
                self.operations.push(make(count));
            }
            Typed(make) => {
                let [value, datatype] = arguments.as_slice() else {
                    return Err(argument_count(
                        operator,
                        "a value and a type",
                        arguments.len(),
                        span,
                    ));
                };
                let TermKind::Type(expression) = &datatype.kind else {
                    return Err(TranslationError::TypeExpected {
                        operator: operator.name().to_owned(),
                    }
                    .at(datatype.span.or(span)));
                };

                self.term(resolver, scope, value)?;
                let tested = resolver.tested_type(expression, datatype.span.or(span))?;
                let index = u16::try_from(self.types.len()).map_err(|_| {
                    TranslationError::ExpressionTooLarge {
                        limit: StackProgram::OPERAND_LIMIT,
                    }
                    .at(span)
                })?;
                self.types.push(tested);
                self.operations.push(make(index));
            }
        }

        Ok(())
    }

    /// Emits the instructions of the arguments, in order.
    fn arguments(
        &mut self,
        resolver: &dyn TermResolver,
        scope: VariableScope<'_>,
        arguments: &[Term],
    ) -> Result<(), Diagnostic> {
        for argument in arguments {
            self.term(resolver, scope, argument)?;
        }

        Ok(())
    }

    /// Finishes the program of the expression at `span`.
    ///
    /// Fails if the expression has more constants or inputs than an instruction can address.
    pub(crate) fn finish(self, span: Option<Span>) -> Result<StackProgram, Diagnostic> {
        if self.overflow {
            return Err(TranslationError::ExpressionTooLarge {
                limit: StackProgram::OPERAND_LIMIT,
            }
            .at(span));
        }

        let arity = self.inputs.len();
        Ok(StackProgram::with_types(
            self.operations,
            self.constants,
            self.types,
            arity,
        ))
    }
}

#[cfg(test)]
mod tests;
