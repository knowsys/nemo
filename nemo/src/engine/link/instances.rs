//! The instantiations in scope of a program or module, by alias,
//! and the names a reference reaches through each.

use std::collections::HashMap;

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{ModuleError, TranslationError},
    engine::link::module::holds_blocks,
    model::{Identifier, Span, UseDirective},
};

/// The module instantiations of one program or module, by alias.
#[derive(Debug, Default)]
pub(super) struct InstancesByAlias {
    /// The instantiations, by alias.
    pub(super) by_alias: HashMap<String, InstanceInterface>,
}

impl InstancesByAlias {
    /// Records one instantiation, or returns an error if its alias is already taken,
    /// which then keeps standing for the instantiation that took it.
    pub(super) fn add(
        &mut self,
        directive: &UseDirective,
        instance: InstanceInterface,
    ) -> Result<(), Diagnostic> {
        if let Some(earlier) = self.by_alias.get(&directive.alias) {
            let mut problem = ModuleError::DuplicateAlias {
                alias: directive.alias.clone(),
            }
            .at(directive.span);
            if let Some(span) = earlier.span {
                problem = problem.with_label(span, "first used here");
            }

            return Err(problem);
        }

        self.by_alias.insert(directive.alias.clone(), instance);
        Ok(())
    }

    /// Returns the aliases in scope.
    pub(super) fn aliases(&self) -> impl Iterator<Item = &str> {
        self.by_alias.keys().map(String::as_str)
    }

    /// Resolves an `alias::name` reference of a program.
    ///
    /// A public name can stand for another instantiation's public name,
    /// if a `@use` bound an input to one,
    /// so the reference is followed until it reaches a name that is not qualified.
    /// The instantiations that a module makes are not followed like this:
    /// a qualified name behind one of their inputs is a name of the program
    /// (see [lookup](Self::lookup)).
    pub(super) fn resolve(
        &self,
        module: &str,
        name: &str,
        span: Option<Span>,
    ) -> Result<Identifier, Unresolved> {
        let mut reached = self
            .lookup(module, name, span)
            .map_err(Unresolved::Unknown)?;
        let mut passed = vec![(module.to_owned(), name.to_owned())];
        loop {
            let Identifier::Qualified {
                module: next,
                name: offered,
            } = reached
            else {
                return Ok(reached);
            };

            let reference = (next, offered);
            if let Some(start) = passed.iter().position(|earlier| *earlier == reference) {
                return Err(Unresolved::BoundInCycle(Cycle(passed.split_off(start))));
            }

            reached = self
                .lookup(&reference.0, &reference.1, span)
                .map_err(|_| Unresolved::BoundToUnknown)?;
            passed.push(reference);
        }
    }

    /// Resolves an `alias::name` reference to a type name of a module.
    ///
    /// Every type name that the module defines can be referred to,
    /// whatever the module offers with `@output`.
    pub(super) fn resolve_type(
        &self,
        module: &str,
        name: &str,
        span: Option<Span>,
    ) -> Result<Identifier, Diagnostic> {
        let instance = self.instance(module, span)?;
        let Some(resolved) = instance.types.get(name) else {
            let mut known: Vec<&str> = instance.types.keys().map(String::as_str).collect();
            known.sort_unstable();
            let mut problem = TranslationError::UnknownType {
                name: format!("{module}::{name}"),
            }
            .at(span);
            if !known.is_empty() {
                problem = problem.with_note(format!("`{module}` defines: {}", known.join(", ")));
            }

            return Err(problem);
        };

        Ok(resolved.clone())
    }

    /// Returns the instantiation with the given alias.
    fn instance(&self, module: &str, span: Option<Span>) -> Result<&InstanceInterface, Diagnostic> {
        self.by_alias.get(module).ok_or_else(|| {
            let mut known: Vec<&str> = self.aliases().collect();
            known.sort_unstable();
            let mut problem = ModuleError::UnknownModule {
                module: module.to_owned(),
            }
            .at(span);
            if !known.is_empty() {
                problem =
                    problem.with_note(format!("the aliases in use are: {}", known.join(", ")));
            }

            problem
        })
    }

    /// Returns what an `alias::name` reference stands for,
    /// without following the qualified name an input may be bound to.
    pub(super) fn lookup(
        &self,
        module: &str,
        name: &str,
        span: Option<Span>,
    ) -> Result<Identifier, Diagnostic> {
        let instance = self.instance(module, span)?;
        let Some(resolved) = instance.public.get(name) else {
            let mut known: Vec<&str> = instance.public.keys().map(String::as_str).collect();
            known.sort_unstable();
            let mut problem = ModuleError::NotOffered {
                module: module.to_owned(),
                name: name.to_owned(),
            }
            .at(span);
            if !known.is_empty() {
                problem = problem.with_note(format!("`{module}` offers: {}", known.join(", ")));
            } else if let Some(block) = instance.blocks.first() {
                problem = problem.with_note(holds_blocks(&instance.module, block));
            }

            return Err(problem);
        };

        Ok(resolved.clone())
    }
}

/// Why an `alias::name` reference stands for no name of the program.
///
/// The reference itself may be wrong, which is a problem where it is written.
/// Otherwise it names an input that its module offers, and the problem is that of a `@use`:
/// an offered input stands for the name that the `@use` of its module binds it to.
#[derive(Debug)]
pub(super) enum Unresolved {
    /// No module is used under the alias, or the module does not offer the name.
    Unknown(Diagnostic),
    /// The bindings lead from the reference to an `alias::name` that is unknown.
    BoundToUnknown,
    /// The bindings lead from the reference around a cycle.
    BoundInCycle(Cycle),
}

/// The `alias::name` references of a cycle, as pairs of alias and name.
///
/// Each names an offered input that the `@use` with its alias binds to the next reference,
/// and the last one to the first.
#[derive(Debug)]
pub(super) struct Cycle(Vec<(String, String)>);

impl Cycle {
    /// Returns whether a binding of the `@use` with the given alias to the reference
    /// `module::name` is part of the cycle.
    pub(super) fn binds(&self, alias: &str, module: &str, name: &str) -> bool {
        let bound_to = self.0.iter().cycle().skip(1);
        self.0
            .iter()
            .zip(bound_to)
            .any(|((user, _), (target, offered))| {
                user == alias && target == module && offered == name
            })
    }
}

/// One module instantiation: which names a reference may reach, and what
/// each of them stands for.
#[derive(Debug)]
pub(super) struct InstanceInterface {
    /// The names the module offers with `@output`, by the unqualified name a reference uses.
    ///
    /// A name of the module's own maps to what the instantiation renamed it to.
    /// An input maps to the predicate it was bound to, which belongs to the using program.
    pub(super) public: HashMap<String, Identifier>,
    /// The type names that the module defines, by the unqualified name a reference uses,
    /// each mapped to the type name in the linked program.
    pub(super) types: HashMap<String, Identifier>,
    /// The names of the `@module` blocks directly inside the module,
    /// which a note names when the module offers nothing.
    pub(super) blocks: Vec<String>,
    /// The module's name, as the `@use` writes it.
    pub(super) module: String,
    /// The span of the `@use`, for diagnostics.
    pub(super) span: Option<Span>,
}
