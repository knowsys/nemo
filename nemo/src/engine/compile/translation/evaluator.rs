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
        sources::Sources,
    },
    model::{Fact, Identifier, Span, Term, TypeExpression},
};

/// Evaluates terms as a translation of the loaded program evaluates them,
/// with the program's names, parameter values, `@type` definitions and blank nodes.
///
/// It borrows what it reads and changes nothing,
/// so tracing can evaluate the terms of a fact or a selection without a translation.
pub(crate) struct TermEvaluator<'a> {
    /// The translation state of the loaded program.
    state: &'a TranslationState,
    /// The dictionary that holds the nulls of the program's blank nodes.
    dictionary: &'a Dictionary,
    /// The label scope of the program's blank nodes,
    /// or `None` if no program has created one.
    program_blanks: Option<LabelScope>,
    /// The registered source texts, which a hint can quote.
    sources: &'a Sources,
    /// The context in which ground expressions are evaluated.
    context: EvaluationContext,
}

impl<'a> TermEvaluator<'a> {
    /// Creates an evaluator over the translation state of the loaded program,
    /// the dictionary and the source texts of its engine,
    /// which evaluates ground expressions in `context`.
    pub(crate) fn new(
        state: &'a TranslationState,
        dictionary: &'a Dictionary,
        sources: &'a Sources,
        context: EvaluationContext,
    ) -> Self {
        Self {
            state,
            dictionary,
            program_blanks: dictionary.find_shared_label_scope(PROGRAM_BLANK_NODES),
            sources,
            context,
        }
    }

    /// Evaluates a ground term into a value, as [evaluate](crate::analysis::evaluate) does.
    pub(crate) fn evaluate(&self, term: &Term) -> Result<DataValue, Diagnostic> {
        analysis::evaluate(self, term)
    }

    /// Returns the fact with named arguments placed at their declared positions,
    /// or `None` if the fact has no named arguments.
    pub(crate) fn positional_fact(&self, fact: &Fact) -> Result<Option<Fact>, Diagnostic> {
        let text = |span: Span| self.sources.span_text(span).map(str::to_owned);
        place_fact_arguments(fact, &self.state.normalization_context(self, &text))
    }

    /// Returns whether the program has a blank node with this label.
    pub(crate) fn knows_blank_node(&self, label: &str) -> bool {
        self.labeled_null(label).is_some()
    }

    /// Returns the id of the null that the program's blank node with this label stands for.
    fn labeled_null(&self, label: &str) -> Option<u64> {
        self.dictionary
            .find_labeled_null(self.program_blanks?, label)
    }
}

/// The evaluator gives terms the names of the program's scope, the values of its parameters,
/// and its `@type` definitions,
/// and a blank node stands for the null that the program created for its label.
impl TermResolver for TermEvaluator<'_> {
    fn resolve(&self, identifier: &Identifier, span: Option<Span>) -> Result<String, Diagnostic> {
        self.state.resolve_at(identifier, span)
    }

    fn parameter(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        self.state.parameter_value(name, span)
    }

    fn blank_node(&self, label: &str) -> DataValue {
        let id = self
            .labeled_null(label)
            .expect("an evaluated term names only blank nodes of the program");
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
