//! Declarations: the `@type`, `@declare` and `@input` directives,
//! the types that their type expressions describe,
//! and the check of a declaration that arrives after data against what is stored.

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, DomainSet, LabelBound, MapShape, TupleShape, Type, ValueDomain},
};

use crate::{
    analysis::PredicateDeclaration,
    diagnostics::{AboutPredicate, ModuleError, TranslationError, TypeError},
    engine::{compile::translation::Validator, stores::Registered},
    model::{
        BaseType, DeclareDirective, Identifier, InputDirective, Operator, Span, TypeDirective,
        TypeExpression, TypeLabel,
    },
    values::TypeSyntax,
};

impl Validator<'_> {
    /// Returns the type that a type expression describes.
    ///
    /// Labels and map keys are resolved against the program's prefixes and base,
    /// like the values checked against them.
    /// A `decimal` column includes integers,
    /// since the canonical form of a decimal with an integer value is an integer.
    /// A name that a `@type` declares stands for the values with that label,
    /// so a recursive declaration needs no unfolding.
    /// Writing out the shape of such a label is an error, since its name is the type.
    pub(super) fn declared_type(
        &self,
        expression: &TypeExpression,
        span: Option<Span>,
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
                let name = self.resolve(identifier, span)?;
                let Some(definition) = self.state.type_definitions.get(&name) else {
                    return Err(TranslationError::UnknownType {
                        name: identifier.to_string(),
                    }
                    .at(span));
                };

                let domain = match definition {
                    TypeExpression::Map { .. } => ValueDomain::Map,
                    _ => ValueDomain::Tuple,
                };
                Type::declared(&name, domain)
            }
            TypeExpression::Tuple { label, .. } | TypeExpression::Map { label, .. }
                if self.is_declared_label(label, span)? =>
            {
                let TypeLabel::Named(name) = label else {
                    unreachable!("only a named label has a `@type`")
                };

                return Err(TypeError::DeclaredLabelWrittenOut {
                    name: name.to_string(),
                }
                .at(span)
                .with_hint(format!("write `{name}`")));
            }
            TypeExpression::Tuple { label, fields } => self.tuple_type(label, fields, span)?,
            TypeExpression::Map { label, fields } => self.map_type(label, fields, span)?,
            TypeExpression::Union(members) => {
                let mut united = Type::EMPTY;
                for member in members {
                    united = united.union(&self.declared_type(member, span)?);
                }

                united
            }
        })
    }

    /// Returns the type that a `@type` definition declares for its label,
    /// which is its shape written out.
    ///
    /// A field whose type is another declared label refers to it by name.
    pub(super) fn definition_type(
        &self,
        definition: &TypeExpression,
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        match definition {
            TypeExpression::Tuple { label, fields } => self.tuple_type(label, fields, span),
            TypeExpression::Map { label, fields } => self.map_type(label, fields, span),
            other => self.declared_type(other, span),
        }
    }

    /// Returns whether a structured type's label has a `@type`.
    fn is_declared_label(&self, label: &TypeLabel, span: Option<Span>) -> Result<bool, Diagnostic> {
        let TypeLabel::Named(name) = label else {
            return Ok(false);
        };

        Ok(self
            .state
            .type_definitions
            .contains_key(&self.resolve(name, span)?))
    }

    /// Returns the type of the tuples of a written-out tuple type.
    fn tuple_type(
        &self,
        label: &TypeLabel,
        fields: &[TypeExpression],
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        Ok(Type::tuple(TupleShape {
            label: self.declared_label(label, span)?,
            elements: fields
                .iter()
                .map(|field| self.declared_type(field, span))
                .collect::<Result<_, _>>()?,
        }))
    }

    /// Returns the type of the maps of a written-out map type.
    ///
    /// Fails for a key written twice.
    fn map_type(
        &self,
        label: &TypeLabel,
        fields: &[(String, TypeExpression)],
        span: Option<Span>,
    ) -> Result<Type, Diagnostic> {
        let mut pairs = Vec::with_capacity(fields.len());
        for (key, field) in fields {
            let key = DataValue::iri(self.resolve(&Identifier::bare(key.clone()), span)?);
            pairs.push((key, self.declared_type(field, span)?));
        }

        let label = self.declared_label(label, span)?;
        let Some(shape) = MapShape::new(label, pairs) else {
            let repeated = fields
                .iter()
                .enumerate()
                .find(|(position, (key, _))| {
                    fields[..*position]
                        .iter()
                        .any(|(earlier, _)| earlier == key)
                })
                .map(|(_, (key, _))| key.clone())
                .expect("a map type fails to build only for a repeated key");
            return Err(TranslationError::DuplicateMapKey { key: repeated }.at(span));
        };

        Ok(Type::map(shape))
    }

    /// Returns the bound on the label that a declared structured type states.
    fn declared_label(
        &self,
        label: &TypeLabel,
        span: Option<Span>,
    ) -> Result<LabelBound, Diagnostic> {
        Ok(match label {
            TypeLabel::Unlabeled => LabelBound::Exactly(None),
            TypeLabel::Anonymous => LabelBound::Unknown,
            TypeLabel::Named(name) => LabelBound::Exactly(Some(self.resolve(name, span)?.into())),
        })
    }

    /// Records a `@type` directive, which declares the element types of every value with its
    /// label, and a name for type expressions.
    ///
    /// The definitions are validated once every `@type` directive is recorded,
    /// so they may refer to each other in any order.
    pub(super) fn type_directive(&mut self, directive: &TypeDirective) -> Result<(), Diagnostic> {
        let label = match &directive.definition {
            TypeExpression::Tuple { label, .. } | TypeExpression::Map { label, .. } => label,
            _ => {
                return Err(TranslationError::TypeNotConstructor.at(directive.span));
            }
        };
        let TypeLabel::Named(identifier) = label else {
            return Err(TranslationError::TypeUnnamed.at(directive.span));
        };
        if let Identifier::Bare(name) = identifier {
            if BaseType::from_name(name).is_some() {
                return Err(
                    TranslationError::TypeLabelIsBaseType { name: name.clone() }.at(directive.span)
                );
            }
            if Operator::from_name(name.as_str()).is_some() {
                return Err(
                    TranslationError::TypeLabelIsBuiltin { name: name.clone() }.at(directive.span)
                );
            }
        }

        let name = self.resolve(identifier, directive.span)?;
        match self.state.type_definitions.get(&name) {
            // Every instance of a module declares the module's types again,
            // with the same definitions.
            Some(definition) if *definition == directive.definition => Ok(()),
            Some(_) => Err(TranslationError::DuplicateType {
                name: identifier.to_string(),
            }
            .at(directive.span)),
            None => {
                self.state
                    .type_definitions
                    .insert(name, directive.definition.clone());
                Ok(())
            }
        }
    }

    /// Returns the resolved label that a `@type` directive declares, if it names one.
    pub(super) fn defined_label(&self, directive: &TypeDirective) -> Option<String> {
        match &directive.definition {
            TypeExpression::Tuple {
                label: TypeLabel::Named(identifier),
                ..
            }
            | TypeExpression::Map {
                label: TypeLabel::Named(identifier),
                ..
            } => self.resolve(identifier, directive.span).ok(),
            _ => None,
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
        let types = declare
            .columns
            .iter()
            .map(|column| self.declared_type(&column.datatype, declare.span))
            .collect::<Result<_, _>>()?;
        let declaration = PredicateDeclaration {
            types,
            names: declare
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            span: declare.span,
        };
        if self
            .state
            .declarations
            .insert(name.clone(), declaration)
            .is_some()
        {
            return Err(TranslationError::DuplicateDeclaration {
                predicate: declare.predicate.to_string(),
            }
            .at(declare.span));
        }

        Ok(name)
    }

    /// Records an `@input` directive, which names a predicate that a `@use` of the program
    /// binds to a predicate of the using program.
    ///
    /// Returns the resolved predicate if the directive declares columns,
    /// which declare the predicate like a `@declare`.
    /// The predicate is marked open, since it may contain anything that its column types allow.
    /// A second `@input` of the same predicate is refused, as linking refuses it in a module.
    /// `preloaded` says whether the directive's statement was already loaded.
    pub(super) fn input_directive(
        &mut self,
        input: &InputDirective,
        preloaded: bool,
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
            let declaration = PredicateDeclaration {
                types: columns
                    .iter()
                    .map(|column| self.declared_type(&column.datatype, input.span))
                    .collect::<Result<_, _>>()?,
                names: columns.iter().map(|column| column.name.clone()).collect(),
                span: input.span,
            };
            if self
                .state
                .declarations
                .insert(name.clone(), declaration)
                .is_some()
            {
                return Err(TranslationError::DuplicateDeclaration {
                    predicate: input.predicate.to_string(),
                }
                .at(input.span));
            }

            declared = Some(name.clone());
        }

        // Running the program directly leaves the input unbound, which gets a warning.
        // A check looks at a module on its own, whose inputs are bound later,
        // and a preloaded statement was already warned about, so neither warns.
        if !self.is_check() && !preloaded {
            self.warn(
                TranslationError::InputUnsupplied {
                    predicate: input.predicate.to_string(),
                }
                .at(input.span)
                .with_predicate(name.clone()),
            );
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
    /// The stored types describe the delivered columns, and the declaration the kept columns,
    /// so a column that the load leaves out stores nothing to check.
    pub(super) fn check_declaration_against_store(
        &self,
        name: &str,
        span: Option<Span>,
    ) -> Result<(), Diagnostic> {
        let Some(&Registered { table, arity }) = self.stores.predicates.get(name) else {
            return Ok(());
        };
        let Some(seeds) = self.state.seeds.get(&table) else {
            return Ok(());
        };
        let Some(declaration) = self.state.declarations.get(name) else {
            return Ok(());
        };

        let layout = self.state.plan.stored_layout(name, arity);
        for (column, declared) in declaration.types.iter().enumerate() {
            let Some(seed) = layout
                .delivered_position(column)
                .and_then(|position| seeds.get(position))
            else {
                continue;
            };
            if !seed.is_subset(declared, &self.state.label_types) {
                return Err(TypeError::StoredValuesExcluded {
                    name: name.to_owned(),
                    column: column + 1,
                    stored: TypeSyntax::of(seed).to_string(),
                }
                .at(span));
            }
        }

        Ok(())
    }
}
