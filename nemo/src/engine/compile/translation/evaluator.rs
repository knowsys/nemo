//! The evaluation of terms of the loaded program outside a translation.

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::{Dictionary, LabelScope},
    function::{EvaluationContext, TestedType},
    value::{DataValue, ReferencedTypes},
};

use crate::{
    analysis::{self, TermResolver, place_fact_arguments},
    engine::{
        compile::translation::{TranslationState, validator::PROGRAM_BLANK_NODES},
        link::InstanceNames,
    },
    model::{Fact, Identifier, Span, Term, TypeExpression},
};

/// Evaluates terms as a translation of the loaded program evaluates them,
/// with the program's names, parameter values, `@type` definitions and blank nodes.
///
/// It borrows what it reads and changes nothing,
/// so tracing can evaluate the terms of a fact or a selection without a translation.
/// Such terms can quote the values that the engine wrote,
/// in which a null has a number and not the label of a blank node:
/// [reading_null_numbers](Self::reading_null_numbers) makes the evaluator read them.
/// They can also name a predicate of a module,
/// which [reading_paths](Self::reading_paths) makes it resolve.
pub(crate) struct TermEvaluator<'a> {
    /// The translation state of the loaded program.
    state: &'a TranslationState,
    /// The dictionary that holds the nulls of the program's blank nodes.
    dictionary: &'a Dictionary,
    /// The label scope of the program's blank nodes,
    /// or `None` if no program has created one.
    program_blanks: Option<LabelScope>,
    /// The context in which ground expressions are evaluated.
    context: EvaluationContext,
    /// Whether a blank node whose label is the number of a null stands for that null.
    reads_null_numbers: bool,
    /// The names of the module instances by which a qualified name is resolved,
    /// or `None` if the evaluator refuses a qualified name.
    instances: Option<&'a InstanceNames>,
}

impl<'a> TermEvaluator<'a> {
    /// Creates an evaluator over the translation state of the loaded program
    /// and the dictionary of its engine,
    /// which evaluates ground expressions in `context`.
    pub(crate) fn new(
        state: &'a TranslationState,
        dictionary: &'a Dictionary,
        context: EvaluationContext,
    ) -> Self {
        Self {
            state,
            dictionary,
            program_blanks: dictionary.find_shared_label_scope(PROGRAM_BLANK_NODES),
            context,
            reads_null_numbers: false,
            instances: None,
        }
    }

    /// Returns the evaluator for terms that quote values as the engine writes them.
    ///
    /// The engine writes a null as `_:` and its number.
    /// A blank node with the number of a null as its label then stands for that null,
    /// also if the program has a blank node with the same label.
    /// Any other blank node stands for the null of the program's blank node with its label.
    pub(crate) fn reading_null_numbers(mut self) -> Self {
        self.reads_null_numbers = true;
        self
    }

    /// Returns the evaluator for terms that name a predicate of a module by `alias::name`.
    ///
    /// Such a name then stands for what `instances` say
    /// (see [InstanceNames::predicate]).
    pub(in crate::engine) fn reading_paths(mut self, instances: &'a InstanceNames) -> Self {
        self.instances = Some(instances);
        self
    }

    /// Evaluates a ground term into a value, as [evaluate](crate::analysis::evaluate) does.
    pub(crate) fn evaluate(&self, term: &Term) -> Result<DataValue, Diagnostic> {
        analysis::evaluate(self, term)
    }

    /// Returns the fact with named arguments placed at their declared positions,
    /// or `None` if the fact has no named arguments.
    ///
    /// The fact is given from outside the program, so its positions lie in no source text,
    /// and a hint quotes its terms as the model writes them.
    pub(crate) fn positional_fact(&self, fact: &Fact) -> Result<Option<Fact>, Diagnostic> {
        let text = |_: Span| None;
        place_fact_arguments(fact, &self.state.normalization_context(self, &text))
    }

    /// Returns whether a blank node with this label stands for a null.
    pub(crate) fn knows_blank_node(&self, label: &str) -> bool {
        self.labeled_null(label).is_some()
    }

    /// Returns whether a blank node with this label stands for no null yet,
    /// but will stand for the null with the label as its number if that null is created.
    pub(crate) fn awaits_null(&self, label: &str) -> bool {
        self.null_number(label).is_some() && self.labeled_null(label).is_none()
    }

    /// Returns the number of a null that a label is,
    /// or `None` if it is none or the evaluator does not
    /// [read such numbers](Self::reading_null_numbers).
    ///
    /// The number of a null is written without a sign and without leading zeros.
    fn null_number(&self, label: &str) -> Option<u64> {
        let number: u64 = label.parse().ok()?;

        (self.reads_null_numbers && number.to_string() == label).then_some(number)
    }

    /// Returns the id of the null that a blank node with this label stands for:
    /// the null with the label as its number, if the evaluator
    /// [reads such numbers](Self::reading_null_numbers),
    /// or else the null of the program's blank node with the label.
    fn labeled_null(&self, label: &str) -> Option<u64> {
        let numbered = self
            .null_number(label)
            .and_then(|number| self.dictionary.numbered_null(number));

        numbered.or_else(|| {
            self.dictionary
                .find_labeled_null(self.program_blanks?, label)
        })
    }
}

/// The evaluator gives terms the names of the program's scope, the values of its parameters,
/// and its `@type` definitions,
/// and a blank node stands for the null that the program created for its label,
/// or for the null with its label as number.
/// A qualified name stands for a predicate of a module if the evaluator
/// [reads paths](TermEvaluator::reading_paths), and is refused otherwise.
impl TermResolver for TermEvaluator<'_> {
    fn resolve(&self, identifier: &Identifier, span: Option<Span>) -> Result<String, Diagnostic> {
        match (identifier, self.instances) {
            (Identifier::Qualified { module, name }, Some(instances)) => {
                instances.predicate(module, name, span)
            }
            _ => self.state.resolve_at(identifier, span),
        }
    }

    fn parameter(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        self.state.parameter_value(name, span)
    }

    fn blank_node(&self, label: &str) -> DataValue {
        let id = self
            .labeled_null(label)
            .expect("an evaluated term names only blank nodes that stand for a null");
        DataValue::null(id)
    }

    fn referenced_types(&self) -> &ReferencedTypes {
        &self.state.referenced_types
    }

    fn tested_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<TestedType, Diagnostic> {
        self.state.tested_type(expression, span)
    }

    fn context(&self) -> EvaluationContext {
        self.context
    }
}
