//! The types that references stand for.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
};

use crate::{
    management::TableId,
    value::typing::{Reference, Type, TypeName},
};

/// The types that the [references](Reference) in the types of a program stand for.
///
/// A reference stands for the type of a defined type name, or for the type of a table column.
/// These types have no references themselves, only the components of their shapes have.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReferencedTypes {
    /// The type of each defined type name, with that type name for its values.
    definitions: BTreeMap<Box<str>, Type>,
    /// The types of the columns of each table, or `None` if no table has any.
    columns: Option<HashMap<TableId, Vec<Type>>>,
}

impl ReferencedTypes {
    /// The types in which no reference stands for one.
    pub const NONE: Self = Self {
        definitions: BTreeMap::new(),
        columns: None,
    };

    /// Defines the type of a type name.
    ///
    /// The values of the type get the type name.
    /// `defined` must have no references outside the components of its shapes.
    pub fn define(&mut self, name: &TypeName, defined: Type) {
        debug_assert!(
            defined.references().is_empty(),
            "the type of `{}` refers to another type at its top",
            name.as_str()
        );
        self.definitions
            .insert(name.as_str().into(), defined.named(name));
    }

    /// Returns the type of a defined type name, or `None` if the name is not defined.
    pub fn defined(&self, name: &str) -> Option<&Type> {
        self.definitions.get(name)
    }

    /// Returns the types of the columns of each table, or `None` if no table has any.
    pub fn columns(&self) -> Option<&HashMap<TableId, Vec<Type>>> {
        self.columns.as_ref()
    }

    /// Returns the types of the columns of a table, or `None` if the table has none here.
    pub fn columns_of(&self, table: TableId) -> Option<&[Type]> {
        self.columns.as_ref()?.get(&table).map(Vec::as_slice)
    }

    /// Returns the types of the columns of each table, to change them.
    ///
    /// The type of a column must have no references outside the components of its shapes.
    pub fn columns_mut(&mut self) -> &mut HashMap<TableId, Vec<Type>> {
        self.columns.get_or_insert_default()
    }

    /// Returns what a reference stands for, or `None` if it is not known here.
    pub fn referenced(&self, reference: &Reference) -> Option<&Type> {
        match reference {
            Reference::Named(name) => self.defined(name.as_str()),
            Reference::Column(table, position) => self.columns.as_ref()?.get(table)?.get(*position),
        }
    }

    /// Returns a type with its references replaced by what they stand for.
    ///
    /// The references inside the shapes stay.
    /// A reference that is not known here may stand for any value, so the result is then
    /// [ANY](Type::ANY).
    pub fn resolved<'a>(&self, datatype: &'a Type) -> Cow<'a, Type> {
        if datatype.references().is_empty() {
            return Cow::Borrowed(datatype);
        }
        if datatype
            .references()
            .iter()
            .any(|reference| self.referenced(reference).is_none())
        {
            return Cow::Owned(Type::ANY);
        }

        Cow::Owned(self.expanded(datatype).into_owned())
    }

    /// Returns a type with its references replaced by what they stand for,
    /// as [resolved](Self::resolved) does, but with nothing for a reference that is not known
    /// here.
    ///
    /// The result contains only values that the type is known to contain.
    pub(super) fn expanded<'a>(&self, datatype: &'a Type) -> Cow<'a, Type> {
        if datatype.references().is_empty() {
            return Cow::Borrowed(datatype);
        }

        let mut expanded = datatype.without_references();
        let mut pending: Vec<&Reference> = datatype.references().iter().collect();
        let mut seen: Vec<&Reference> = Vec::new();
        while let Some(reference) = pending.pop() {
            if seen.contains(&reference) {
                continue;
            }
            seen.push(reference);

            if let Some(referenced) = self.referenced(reference) {
                expanded = expanded.union(&referenced.without_references());
                pending.extend(referenced.references());
            }
        }

        Cow::Owned(expanded)
    }
}
