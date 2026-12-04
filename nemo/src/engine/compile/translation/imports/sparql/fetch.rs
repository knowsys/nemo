//! Bound SPARQL imports: compiling one into the fetch rule that is evaluated during
//! reasoning.

use std::collections::{HashMap, HashSet};

use nemo_io::{selection::RowSelection, sparql::QueryShape};
use nemo_physical::{
    diagnostics::{Count, Diagnostic},
    management::TableId,
};

use crate::{
    analysis::{constant_value, normalize_body},
    diagnostics::TranslationError,
    engine::{
        compile::compiled::{CompiledFetch, CompiledRule, FetchColumn, HeadAtom},
        compile::layout::SourceColumn,
        compile::translation::{
            Validator,
            compiler::RuleCompiler,
            imports::{PendingImport, sparql::SparqlImportSpec},
            unsupported,
        },
    },
    model::{Atom, TermKind, VariableKind},
};

/// Returns the position in the query's projection of each column that the import names,
/// which the atoms of the `where` clause refer to.
///
/// Every column must be named, and `source_width`, the number of projected variables,
/// is part of the error if none is.
/// A name given twice was refused when the import's columns were checked.
fn column_positions(
    import: &PendingImport,
    source_width: usize,
) -> Result<HashMap<&str, SourceColumn>, Diagnostic> {
    if import.variables.is_empty() {
        return Err(TranslationError::ImportColumnCount {
            declared: Count(0),
            arity: source_width.into(),
        }
        .at(import.span)
        .with_hint("name the columns after the predicate: `@import q(?x, ?y) from …`"));
    }

    Ok(import
        .variables
        .iter()
        .enumerate()
        .map(|(index, variable)| (variable.as_str(), SourceColumn::new(index)))
        .collect())
}

impl<'a> Validator<'a> {
    /// Compiles a bound import into its fetch rule,
    /// and returns the rule with the written names of its rule columns.
    ///
    /// The atoms of the `where` clause are the body,
    /// in which constants and repeated variables are normalized as in any rule,
    /// and the import's table is the head.
    /// The fetch records which stored column of each atom binds which projected variable.
    /// The rule fetches instead of joining,
    /// and is otherwise stratified and evaluated like any other rule,
    /// also after [extend](crate::engine::Engine::extend) adds facts.
    pub(super) fn bound_sparql_import(
        &mut self,
        import: &PendingImport,
        spec: &SparqlImportSpec,
        table: TableId,
        selection: RowSelection,
    ) -> Result<(CompiledRule, Vec<Option<String>>), Diagnostic> {
        let positions = column_positions(import, spec.layout.source_width())?;
        if let QueryShape::Opaque(reason) = spec.query.shape() {
            let reason = reason.to_owned();
            return Err(TranslationError::OpaqueQueryBound { reason }.at(import.span));
        }

        let scratch = self.fetch_scratch(&import.predicate, spec.layout.delivered_width())?;

        let mut atoms = Vec::with_capacity(import.bindings.len());
        for atom in &import.bindings {
            atoms.push(self.binding_columns(atom, &import.predicate, &positions)?);
        }

        let written: Vec<&Atom> = import.bindings.iter().collect();
        let body = normalize_body(&written, Vec::new(), &*self)?;
        let mut compiler = RuleCompiler::new(self);
        for atom in &body.atoms {
            compiler.body_atom(atom)?;
        }
        for condition in &body.conditions {
            compiler.condition(condition)?;
        }

        // The head has the delivered columns, each the id of its column's variable,
        // which an atom binds, or which is fresh if no atom binds it.
        let mut columns = Vec::with_capacity(spec.layout.delivered_width());
        for (column, variable) in spec.layout.source_columns().zip(&import.variables) {
            if spec.layout.delivers(column) {
                columns.push(compiler.variable(variable));
            }
        }

        let names = compiler.source_names(compiler.variables);

        let compiled = CompiledRule {
            variables: compiler.variables,
            // A fetch rule joins nothing, and its order stays the identity,
            // since the fetch records each match's values by variable id,
            // and the proof search reads them back the same way.
            // The order chooser never sees a fetch rule,
            // since fetch rules move to their reserved rule indices after it has run.
            order: (0..compiler.variables).collect(),
            body: compiler.body,
            filters: compiler.filters,
            bindings: Vec::new(),
            computed: Vec::new(),
            negated: Vec::new(),
            heads: vec![HeadAtom { table, columns }],
            aggregate: None,
            existential: None,
            never_fires: false,
            nondeterministic: false,
            fetch: Some(CompiledFetch {
                endpoint: spec.endpoint.clone(),
                query: spec.query.clone(),
                headers: spec.headers.clone(),
                page_size: spec.page_size,
                selection,
                layout: spec.layout.clone(),
                predicate: import.predicate.clone(),
                atoms,
                scratch,
                span: import.span,
                on_error: spec.on_error,
            }),
        };

        Ok((compiled, names))
    }

    /// Returns the scratch table with `width` columns,
    /// through which a bound import's fetches deduplicate their rows.
    ///
    /// It persists across translations, and one of another width is replaced,
    /// as after a [reload](crate::engine::Engine::reload) that projects the import differently.
    fn fetch_scratch(&mut self, predicate: &str, width: usize) -> Result<TableId, Diagnostic> {
        let kept = match self.state.scratch.get(predicate) {
            Some(&scratch) if self.stores.manager.arity(scratch) == width => Some(scratch),
            Some(&scratch) => {
                self.stores.manager.drop_table(scratch);
                None
            }
            None => None,
        };

        Ok(match kept {
            Some(scratch) => scratch,
            None => {
                let scratch = self
                    .stores
                    .manager
                    .register(format!("{predicate}#fetch"), width);
                self.state.scratch.insert(predicate.to_owned(), scratch);
                scratch
            }
        })
    }

    /// Checks one atom of a bound import's `where` clause,
    /// and returns how the fetch reads each of the atom's stored columns.
    ///
    /// The columns are read off the atom as written, which is then normalized and compiled as a
    /// body atom.
    /// A variable repeated within the atom binds its projected variable at its first column
    /// only, since a `VALUES` block names each variable once,
    /// and the compiler's identity filter keeps the meaning of the repetition.
    /// `positions` contains the position in the projection of each named column.
    fn binding_columns(
        &self,
        atom: &Atom,
        predicate: &str,
        positions: &HashMap<&str, SourceColumn>,
    ) -> Result<Vec<FetchColumn>, Diagnostic> {
        if atom.labels.is_some() {
            return Err(unsupported(
                "a named argument in an atom of a `where` clause",
                atom.span,
            ));
        }

        let name = self.resolve(&atom.predicate, atom.span)?;
        if name == predicate {
            return Err(TranslationError::BindingSelf { predicate: name }.at(atom.span));
        }

        let layout = self.state.plan.layout_of(&name, atom.terms.len());
        let mut columns = Vec::with_capacity(atom.terms.len());
        let mut bound_here: HashSet<SourceColumn> = HashSet::new();
        for (kept, term) in layout.kept_columns().zip(&atom.terms) {
            let column = match &term.kind {
                TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                    match positions.get(variable.name.as_str()) {
                        Some(&source) if bound_here.insert(source) => FetchColumn::Bound(source),
                        Some(_) => FetchColumn::Free,
                        None => {
                            return Err(TranslationError::BindingVariableUnknown {
                                variable: variable.name.clone(),
                            }
                            .at(term.span.or(atom.span)));
                        }
                    }
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                    FetchColumn::Free
                }
                TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
                    FetchColumn::Constant(self.global(&variable.name, term.span)?)
                }
                TermKind::Variable(_) => {
                    return Err(TranslationError::BindingTermKind.at(term.span.or(atom.span)));
                }
                // A term that calls a nondeterministic function is no constant.
                _ if term.is_ground() => match constant_value(self, term)? {
                    Some(value) => FetchColumn::Constant(value),
                    None => {
                        return Err(TranslationError::BindingTermKind.at(term.span.or(atom.span)));
                    }
                },
                _ => {
                    return Err(TranslationError::BindingTermKind.at(term.span.or(atom.span)));
                }
            };
            if !layout.is_pruned(kept) {
                columns.push(column);
            }
        }

        Ok(columns)
    }
}
