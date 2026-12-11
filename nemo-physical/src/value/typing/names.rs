//! The type names of a type, per domain.

use crate::value::{DomainSet, ValueDomain, typing::TypeName};

/// The type names under which the values of a type are known, per domain.
///
/// A domain without an entry has no type name.
/// The entries are sorted by domain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(super) struct Names(Vec<(ValueDomain, Naming)>);

/// What is known of the type names of the values of one domain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Naming {
    /// Every value has one of these type names.
    ///
    /// The type names are sorted, there is at least one, and none fits another.
    Among(Box<[TypeName]>),
    /// Every value would need a type name of each side, and no type name fits both sides.
    ///
    /// The domain is kept, since equal values can have different type names.
    Clash(Box<[TypeName]>, Box<[TypeName]>),
}

/// Two sets of type names that met in one place although none fits both,
/// and the domain of the values that they name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameClash {
    /// The domain of the values.
    pub domain: ValueDomain,
    /// The type names of one side.
    pub left: Box<[TypeName]>,
    /// The type names of the other side.
    pub right: Box<[TypeName]>,
}

impl Names {
    /// No type name for any domain.
    pub(super) const NONE: Self = Self(Vec::new());

    /// Returns the type name for every domain of the set.
    pub(super) fn of(domains: DomainSet, name: &TypeName) -> Self {
        Self(
            ValueDomain::ALL
                .iter()
                .filter(|&&domain| domains.contains(domain))
                .map(|&domain| (domain, Naming::Among(Box::new([name.clone()]))))
                .collect(),
        )
    }

    /// Returns whether no domain has a type name.
    pub(super) fn is_none(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the type names of a domain, or `None` if it has none or they clash.
    pub(super) fn among(&self, domain: ValueDomain) -> Option<&[TypeName]> {
        match self.naming(domain)? {
            Naming::Among(names) => Some(names),
            Naming::Clash(..) => None,
        }
    }

    /// Returns what is known of the type names of a domain.
    fn naming(&self, domain: ValueDomain) -> Option<&Naming> {
        self.0
            .binary_search_by_key(&domain, |(named, _)| *named)
            .ok()
            .map(|index| &self.0[index].1)
    }

    /// Returns the domains with an entry in either of two sets of entries, in order.
    fn named_domains<'a>(&'a self, other: &'a Self) -> impl Iterator<Item = ValueDomain> + 'a {
        ValueDomain::ALL
            .iter()
            .copied()
            .filter(move |&domain| self.naming(domain).is_some() || other.naming(domain).is_some())
    }

    /// Returns the type names of the union of two types with the given domains.
    ///
    /// A domain that both types name keeps the type names of both.
    /// A domain that one type has without a type name has none in the union,
    /// since its values cannot be told from the named ones.
    /// A clash on one side only is dropped, as the values of the other side do not clash.
    pub(super) fn union(&self, domains: DomainSet, other: &Self, other_domains: DomainSet) -> Self {
        if self.is_none() && other.is_none() {
            return Self::NONE;
        }

        let mut entries = Vec::new();
        for domain in self.named_domains(other) {
            let (left, right) = (self.naming(domain), other.naming(domain));
            let naming = match (domains.contains(domain), other_domains.contains(domain)) {
                (true, false) => left.cloned(),
                (false, true) => right.cloned(),
                (false, false) => None,
                (true, true) => match (left, right) {
                    (Some(Naming::Among(left)), Some(Naming::Among(right))) => {
                        Some(Naming::Among(joined(left, right)))
                    }
                    (Some(Naming::Clash(..)), Some(Naming::Among(names)))
                    | (Some(Naming::Among(names)), Some(Naming::Clash(..))) => {
                        Some(Naming::Among(names.clone()))
                    }
                    (Some(clash @ Naming::Clash(..)), Some(Naming::Clash(..))) => {
                        Some(clash.clone())
                    }
                    _ => None,
                },
            };
            if let Some(naming) = naming {
                entries.push((domain, naming));
            }
        }

        Self(entries)
    }

    /// Returns the type names of the intersection of two types, which has the given domains.
    ///
    /// A domain that one type names keeps that type's names.
    /// A domain that both name keeps the type names that fit the other side,
    /// and is a clash if there are none.
    pub(super) fn intersect(&self, other: &Self, domains: DomainSet) -> Self {
        if self.is_none() && other.is_none() {
            return Self::NONE;
        }

        let mut entries = Vec::new();
        for domain in self.named_domains(other) {
            if !domains.contains(domain) {
                continue;
            }
            let naming = match (self.naming(domain), other.naming(domain)) {
                (Some(clash @ Naming::Clash(..)), _) | (_, Some(clash @ Naming::Clash(..))) => {
                    clash.clone()
                }
                (Some(Naming::Among(left)), Some(Naming::Among(right))) => {
                    let met = met(left, right);
                    if met.is_empty() {
                        Naming::Clash(left.clone(), right.clone())
                    } else {
                        Naming::Among(met)
                    }
                }
                (Some(one), None) | (None, Some(one)) => one.clone(),
                (None, None) => continue,
            };
            entries.push((domain, naming));
        }

        Self(entries)
    }

    /// Returns whether the type names allow every value of this type where the other is expected.
    ///
    /// A value without a type name is allowed anywhere, and a named value where no type name
    /// is expected.
    /// Where both sides name a domain, each type name of this side must fit one of the other.
    pub(super) fn is_within(&self, other: &Self) -> bool {
        self.0
            .iter()
            .all(|(domain, naming)| match (naming, other.naming(*domain)) {
                (Naming::Among(_), None) => true,
                (Naming::Among(inner), Some(Naming::Among(outer))) => inner
                    .iter()
                    .all(|name| outer.iter().any(|outer| name.fits(outer))),
                (Naming::Clash(..), _) | (_, Some(Naming::Clash(..))) => false,
            })
    }

    /// Returns the entries of the domains for which `other` has no entry.
    pub(super) fn where_unnamed(&self, other: &Self) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(domain, _)| other.naming(*domain).is_none())
                .cloned()
                .collect(),
        )
    }

    /// Returns the entries of the domains in the set.
    pub(super) fn within(&self, domains: DomainSet) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(domain, _)| domains.contains(*domain))
                .cloned()
                .collect(),
        )
    }

    /// Returns the entries with the type names of `other` for each domain that `other` names.
    pub(super) fn replaced_by(&self, other: &Self) -> Self {
        let mut entries: Vec<(ValueDomain, Naming)> = self
            .0
            .iter()
            .filter(|(domain, _)| other.naming(*domain).is_none())
            .chain(&other.0)
            .cloned()
            .collect();
        entries.sort_by_key(|(domain, _)| *domain);
        Self(entries)
    }

    /// Returns the first clash, if a domain has one.
    pub(super) fn clash(&self) -> Option<NameClash> {
        self.0.iter().find_map(|(domain, naming)| match naming {
            Naming::Clash(left, right) => Some(NameClash {
                domain: *domain,
                left: left.clone(),
                right: right.clone(),
            }),
            Naming::Among(_) => None,
        })
    }

    /// Returns the entries without the clashes.
    pub(super) fn without_clashes(&self) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(_, naming)| matches!(naming, Naming::Among(_)))
                .cloned()
                .collect(),
        )
    }

    /// Returns each named domain with its type names, in order. A clash has none.
    pub(super) fn iter(&self) -> impl Iterator<Item = (ValueDomain, &[TypeName])> {
        self.0.iter().filter_map(|(domain, naming)| match naming {
            Naming::Among(names) => Some((*domain, &**names)),
            Naming::Clash(..) => None,
        })
    }
}

/// Returns the type names of values that have a type name of either set.
///
/// A type name that fits another of the result is left out, as the other one covers it.
fn joined(left: &[TypeName], right: &[TypeName]) -> Box<[TypeName]> {
    let mut all: Vec<TypeName> = left.iter().chain(right).cloned().collect();
    all.sort_unstable();
    all.dedup();
    let covered = |name: &TypeName| all.iter().any(|other| other != name && name.fits(other));
    all.iter().filter(|name| !covered(name)).cloned().collect()
}

/// Returns the type names of values that have a type name of both sets:
/// the type names of each set that fit one of the other.
fn met(left: &[TypeName], right: &[TypeName]) -> Box<[TypeName]> {
    let fitting = |names: &[TypeName], others: &[TypeName]| -> Vec<TypeName> {
        names
            .iter()
            .filter(|name| others.iter().any(|other| name.fits(other)))
            .cloned()
            .collect()
    };
    let mut met = fitting(left, right);
    met.extend(fitting(right, left));
    met.sort_unstable();
    met.dedup();
    met.into()
}
