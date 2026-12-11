//! Declarations: the `@type`, `@declare` and `@input` directives,
//! the types that their type expressions describe,
//! and the check of a declaration that arrives after data against what is stored.

use std::{collections::HashMap, sync::Arc};

use nemo_physical::{
    diagnostics::Diagnostic,
    function::TestedType,
    value::{
        DataValue, DomainSet, LabelBound, MapShape, Reference, TupleShape, Type, TypeName,
        ValueDomain,
    },
};

use crate::{
    analysis::PredicateDeclaration,
    diagnostics::{ModuleError, TranslationError, TypeError},
    engine::{
        compile::translation::{TranslationState, Validator},
        stores::Registered,
    },
    model::{
        ArgumentDeclaration, BaseType, DeclareDirective, Identifier, InputDirective, Span,
        TypeDirective, TypeExpression, TypeLabel,
    },
    values::TypeSyntax,
};

/// Where a type expression stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// On its own, or as an alternative of a union that stands on its own.
    Top,
    /// As a component of a tuple or map type.
    Component,
}

/// Returns the alternatives of a type expression: the members of a union, or the expression.
fn alternatives(expression: &TypeExpression) -> &[TypeExpression] {
    match expression {
        TypeExpression::Union(members) => members,
        other => std::slice::from_ref(other),
    }
}

impl TranslationState {
    /// Returns the type that a type expression describes.
    ///
    /// Labels and map keys are resolved against the program's prefixes and base,
    /// like the values checked against them.
    /// A `decimal` column includes integers,
    /// since the canonical form of a decimal with an integer value is an integer.
    /// A type name stands for the values of its definition, under that type name.
    pub(crate) fn declared_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        self.typed(expression, span, Place::Top)
    }

    /// Returns the type that a type expression describes at the given place.
    ///
    /// As a component, a type name is a reference to its definition,
    /// so that a definition can contain itself.
    fn typed(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
        place: Place,
    ) -> Result<Type, Diagnostic> {
        Ok(match expression {
            TypeExpression::Base(BaseType::Any) => Type::ANY,
            TypeExpression::Base(BaseType::String) => Type::of(ValueDomain::String),
            TypeExpression::Base(BaseType::LanguageString) => Type::of(ValueDomain::LanguageString),
            TypeExpression::Base(BaseType::Iri) => Type::of(ValueDomain::Iri),
            TypeExpression::Base(BaseType::Int) => Type::of(ValueDomain::Integer),
            TypeExpression::Base(BaseType::Double) => Type::of(ValueDomain::Double),
            TypeExpression::Base(BaseType::Float) => Type::of(ValueDomain::Float),
            TypeExpression::Base(BaseType::Decimal) => Type::of_domains(DomainSet::EXACT),
            TypeExpression::Base(BaseType::Number) => Type::of_domains(DomainSet::NUMERIC),
            TypeExpression::Base(BaseType::DateTime) => Type::of(ValueDomain::DateTime),
            TypeExpression::Base(BaseType::Date) => Type::of(ValueDomain::Date),
            TypeExpression::Base(BaseType::Time) => Type::of(ValueDomain::Time),
            TypeExpression::Base(BaseType::Duration) => Type::of_domains(DomainSet::DURATION),
            TypeExpression::Base(BaseType::DayTimeDuration) => {
                Type::of(ValueDomain::DayTimeDuration)
            }
            TypeExpression::Base(BaseType::YearMonthDuration) => {
                Type::of(ValueDomain::YearMonthDuration)
            }
            TypeExpression::Base(BaseType::Bool) => Type::of(ValueDomain::Boolean),
            TypeExpression::Base(BaseType::Null) => Type::of(ValueDomain::Null),
            TypeExpression::Base(BaseType::Tuple) => Type::of(ValueDomain::Tuple),
            TypeExpression::Base(BaseType::Map) => Type::of(ValueDomain::Map),
            TypeExpression::Named(identifier) => {
                let Some(name) = self.type_name(identifier, span)? else {
                    return Err(TranslationError::UnknownType {
                        name: identifier.to_string(),
                    }
                    .at(span));
                };

                match place {
                    Place::Component => Type::reference(Reference::Named(name.clone())),
                    // A definition that failed was reported, and excludes nothing.
                    Place::Top => self
                        .referenced_types
                        .defined(name.as_str())
                        .cloned()
                        .unwrap_or(Type::ANY),
                }
            }
            TypeExpression::Tuple { label, fields } => self.tuple_type(label, fields, span)?,
            TypeExpression::Map { label, fields } => self.map_type(label, fields, span)?,
            TypeExpression::Union(members) => {
                let mut united = Type::EMPTY;
                for member in members {
                    united = united.union(&self.typed(member, span, place)?);
                }

                united
            }
        })
    }

    /// Returns the key of a type name
    /// (see [type_name](crate::analysis::NameScope::type_name)).
    ///
    /// Fails for a name that does not resolve, with a diagnostic at `span`.
    fn type_name_key(
        &self,
        identifier: &Identifier,
        span: Option<Span>,
    ) -> Result<String, Diagnostic> {
        match self.scope.type_name(identifier) {
            Some(key) => Ok(key),
            None => self.resolve_at(identifier, span),
        }
    }

    /// Returns the type name that an identifier in a type expression refers to,
    /// or `None` if no `@type` defines it.
    fn type_name(
        &self,
        identifier: &Identifier,
        span: Option<Span>,
    ) -> Result<Option<&TypeName>, Diagnostic> {
        let key = self.type_name_key(identifier, span)?;
        Ok(self.type_names.get(&key))
    }

    /// Returns the type of the tuples of a written-out tuple type.
    fn tuple_type(
        &self,
        label: &TypeLabel,
        fields: &[TypeExpression],
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        Ok(Type::tuple(TupleShape {
            label: self.label_bound(label, span)?,
            elements: fields
                .iter()
                .map(|field| self.typed(field, span, Place::Component))
                .collect::<Result<_, _>>()?,
        }))
    }

    /// Returns the type of the maps of a written-out map type.
    ///
    /// Fails for a key written twice.
    fn map_type(
        &self,
        label: &TypeLabel,
        fields: &[(Identifier, TypeExpression)],
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        let mut pairs = Vec::with_capacity(fields.len());
        for (key, field) in fields {
            let key = DataValue::iri(self.resolve_at(key, span)?);
            pairs.push((key, self.typed(field, span, Place::Component)?));
        }

        let label = self.label_bound(label, span)?;
        let Some(shape) = MapShape::new(label, pairs) else {
            let repeated = fields
                .iter()
                .enumerate()
                .find(|(position, (key, _))| {
                    fields[..*position]
                        .iter()
                        .any(|(earlier, _)| earlier == key)
                })
                .map(|(_, (key, _))| key.to_string())
                .expect("a map type fails to build only for a repeated key");
            return Err(TranslationError::DuplicateMapKey { key: repeated }.at(span));
        };

        Ok(Type::map(shape))
    }

    /// Returns the bound on the label that a tuple or map type states.
    fn label_bound(&self, label: &TypeLabel, span: Option<Span>) -> Result<LabelBound, Diagnostic> {
        Ok(match label {
            TypeLabel::Unlabeled => LabelBound::Exactly(None),
            TypeLabel::Anonymous => LabelBound::Unknown,
            TypeLabel::Named(name) => {
                LabelBound::Exactly(Some(self.resolve_at(name, span)?.into()))
            }
        })
    }

    /// Returns the type that a type expression in a term describes,
    /// with the definitions that its type names refer to.
    pub(crate) fn tested_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<TestedType, Diagnostic> {
        let datatype = self.declared_type(expression, span)?;
        Ok(TestedType::new(
            datatype,
            Arc::new(self.referenced_types.clone()),
        ))
    }
}

impl Validator<'_> {
    /// Returns the type that a type expression describes,
    /// as [TranslationState::declared_type] reads it.
    pub(super) fn declared_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        self.state.declared_type(expression, span)
    }

    /// Creates the type names of the recorded `@type` definitions.
    ///
    /// A type name that is an alternative of another definition fits that definition's
    /// type name, and every type name that it fits in turn.
    pub(super) fn create_type_names(&mut self) {
        let mut fitted: HashMap<String, Vec<&str>> = HashMap::new();
        for (name, definition) in &self.state.type_definitions {
            for alternative in alternatives(definition) {
                if let Some(member) = self.alternative_type_name(alternative) {
                    fitted.entry(member).or_default().push(name);
                }
            }
        }

        let mut type_names = HashMap::new();
        for name in self.state.type_definitions.keys() {
            let mut fits: Vec<&str> = Vec::new();
            let mut pending = vec![name.as_str()];
            while let Some(reached) = pending.pop() {
                for &next in fitted.get(reached).into_iter().flatten() {
                    if !fits.contains(&next) {
                        fits.push(next);
                        pending.push(next);
                    }
                }
            }

            let fits = fits.into_iter().map(Box::from);
            type_names.insert(name.clone(), TypeName::new(name, fits));
        }

        self.state.type_names = type_names;
    }

    /// Returns the key of the type name that an alternative of a definition consists of,
    /// or `None` if the alternative is anything else.
    fn alternative_type_name(&self, alternative: &TypeExpression) -> Option<String> {
        let TypeExpression::Named(identifier) = alternative else {
            return None;
        };

        let key = self.state.type_name_key(identifier, None).ok()?;
        self.state
            .type_definitions
            .contains_key(&key)
            .then_some(key)
    }

    /// Defines the type of the type name that a `@type` directive gives,
    /// and of every type name that is an alternative of its definition.
    ///
    /// Fails for a definition that contains itself outside a tuple or a map.
    pub(super) fn define_type_name(&mut self, directive: &TypeDirective) -> Result<(), Diagnostic> {
        let key = self.state.type_name_key(&directive.name, directive.span)?;
        self.define_type_named(&key, directive.span, &mut Vec::new())
            .map(|_| ())
    }

    /// Defines the type of a type name, if it is not defined yet, and returns it.
    ///
    /// `defining` contains the type names whose definitions have this one as an alternative.
    fn define_type_named(
        &mut self,
        key: &str,
        span: Option<Span>,
        defining: &mut Vec<String>,
    ) -> Result<Type, Diagnostic> {
        if let Some(defined) = self.state.referenced_types.defined(key) {
            return Ok(defined.clone());
        }
        if defining.iter().any(|name| name == key) {
            return Err(TranslationError::TypeContainsItself {
                name: key.to_owned(),
            }
            .at(span));
        }

        let definition = self.state.type_definitions[key].clone();
        defining.push(key.to_owned());
        let mut defined = Type::EMPTY;
        for alternative in alternatives(&definition) {
            let member = match self.alternative_type_name(alternative) {
                Some(member) => self.define_type_named(&member, span, defining)?,
                None => self.state.typed(alternative, span, Place::Top)?,
            };
            defined = defined.union(&member);
        }
        defining.pop();

        let name = self.state.type_names[key].clone();
        self.state.referenced_types.define(&name, defined);
        Ok(self
            .state
            .referenced_types
            .defined(key)
            .expect("the type name was just defined")
            .clone())
    }

    /// Records a `@type` directive: the definition of its type name.
    ///
    /// The definitions are validated once every `@type` directive is recorded,
    /// so they may refer to each other in any order.
    /// Fails for the name of a base type, and for a second definition that differs from the
    /// first.
    pub(super) fn type_directive(&mut self, directive: &TypeDirective) -> Result<(), Diagnostic> {
        let identifier = &directive.name;
        let key = self.state.type_name_key(identifier, directive.span)?;
        if BaseType::from_name(&key).is_some() || key == "_" {
            return Err(TranslationError::TypeNameIsBaseType { name: key }.at(directive.span));
        }

        match self.state.type_definitions.get(&key) {
            // Every instance of a module defines the module's type names again,
            // with the same definitions.
            Some(definition) if *definition == directive.definition => Ok(()),
            Some(_) => Err(TranslationError::DuplicateType {
                name: identifier.to_string(),
            }
            .at(directive.span)),
            None => {
                self.state
                    .type_definitions
                    .insert(key, directive.definition.clone());
                Ok(())
            }
        }
    }

    /// Records a `@declare` directive, and returns its resolved predicate.
    ///
    /// The type analysis checks facts, imports and rule heads against the declared column
    /// types.
    /// Fails for a second declaration of the predicate.
    pub(super) fn declare_directive(
        &mut self,
        declare: &DeclareDirective,
    ) -> Result<String, Diagnostic> {
        let name = self.resolve(&declare.predicate, declare.span)?;
        self.declare_columns(&name, &declare.predicate, &declare.columns, declare.span)?;
        Ok(name)
    }

    /// Records the declared columns of a predicate, given by its resolved name,
    /// from a directive at `span` that writes the predicate as `written`.
    ///
    /// Fails for a second declaration of the predicate.
    fn declare_columns(
        &mut self,
        name: &str,
        written: &Identifier,
        columns: &[ArgumentDeclaration],
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        let declaration = PredicateDeclaration {
            types: columns
                .iter()
                .map(|column| self.declared_type(&column.datatype, span))
                .collect::<Result<_, _>>()?,
            names: columns.iter().map(|column| column.name.clone()).collect(),
            span,
        };
        if self
            .state
            .declarations
            .insert(name.to_owned(), declaration)
            .is_some()
        {
            return Err(TranslationError::DuplicateDeclaration {
                predicate: written.to_string(),
            }
            .at(span));
        }

        Ok(())
    }

    /// Records an `@input` directive, which names a predicate that a `@use` of the program
    /// binds to a predicate of the using program,
    /// or that gets rows through [add_rows](crate::engine::Engine::add_rows).
    ///
    /// Returns the resolved predicate if the directive declares columns,
    /// which declare the predicate like a `@declare`.
    /// The predicate is marked open, since it may contain anything that its column types allow.
    /// A second `@input` of the same predicate is refused, as linking refuses it in a module.
    pub(super) fn input_directive(
        &mut self,
        input: &InputDirective,
    ) -> Result<Option<String>, Diagnostic> {
        let name = self.resolve(&input.predicate, input.span)?;
        if self.state.inputs.contains(&name) {
            return Err(ModuleError::DuplicateInput {
                predicate: input.predicate.to_string(),
            }
            .at(input.span));
        }

        let mut declared = None;
        if let Some(columns) = &input.columns {
            self.declare_columns(&name, &input.predicate, columns, input.span)?;
            declared = Some(name.clone());
        }

        self.state.inputs.insert(name.clone());
        self.state.open.insert(name);
        Ok(declared)
    }

    /// Checks a new declaration against the values that its predicate's table already stores,
    /// as the column types of the stored facts and imports describe them.
    ///
    /// A declaration that excludes stored values is an error,
    /// since those values are stored and cannot be rejected any more.
    pub(super) fn check_declaration_against_store(
        &self,
        name: &str,
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        let Some(&Registered { table, .. }) = self.stores.predicates.get(name) else {
            return Ok(());
        };
        let Some(seeds) = self.state.seeds.get(&table) else {
            return Ok(());
        };
        let Some(declaration) = self.state.declarations.get(name) else {
            return Ok(());
        };

        for (column, (seed, declared)) in seeds.iter().zip(&declaration.types).enumerate() {
            if !seed.is_subset(declared, &self.state.referenced_types) {
                return Err(TypeError::ExistingValuesExcluded {
                    name: name.to_owned(),
                    column: column + 1,
                    stored: TypeSyntax::within(seed, &self.state.referenced_types).to_string(),
                }
                .at(span));
            }
        }

        Ok(())
    }
}
