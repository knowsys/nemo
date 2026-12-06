//! Transformations as named stages.

use std::{any::Any, fmt, sync::Arc};

use crate::pipeline::{Commit, ProofDag, RecoveryContext};

/// A pipeline stage: a named program transformation that rewrites a revision through a
/// [Commit], and that maps proofs over the program it wrote back onto the program it read.
///
/// A stage names the stages that must have run before it.
/// The pipeline checks this as it runs,
/// so a stage list in the wrong order panics at the first stage whose required stage is missing.
/// What a stage writes stays in the language of a loaded program,
/// so it contains no `@use` directive and no module-qualified name, which only linking resolves.
/// A stage reads a program that passed its validation, and writes one that passes it too:
/// it reports no problem and does not fail.
///
/// One run of a stage over one program is an *application*.
/// The stage notes what an application did in a [TransformationRecord](Self::TransformationRecord),
/// which the pipeline keeps with the revision that the application wrote
/// and hands back to [recover_proof](Self::recover_proof).
pub trait Transformation: Send + Sync {
    /// What one application notes about what it did, so that its proofs can be recovered.
    type TransformationRecord: Send + Sync + 'static;

    /// Returns the stage's unique name.
    fn name(&self) -> &'static str;

    /// Returns the names of the stages that must have run before this one.
    fn requires(&self) -> &'static [&'static str] {
        &[]
    }

    /// Rewrites the program through the commit, and returns the record of what it did.
    ///
    /// A stage that cannot rewrite a program leaves it as it is.
    fn apply(&self, commit: &mut Commit<'_>) -> Self::TransformationRecord;

    /// Returns a proof over the program that an application wrote
    /// as a proof over the program that it read.
    ///
    /// The result has the same facts as roots, in the same order,
    /// and each of its nodes is derived by a statement of the program that the application
    /// read.
    /// A node whose statement the application did not write keeps its statement.
    /// The result does not depend on the values in the proof, which a stage cannot read.
    fn recover_proof(
        &self,
        record: &Self::TransformationRecord,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag;

    /// Returns whether the program that an application wrote derives every fact that the
    /// program it read derives for a predicate, given by its resolved name.
    ///
    /// A [trace query](crate::trace::query) reads the stored facts of such a predicate,
    /// and derives any other predicate again from the written program.
    /// The answer may be `false` for any predicate, which is always correct.
    /// A protected predicate is kept whole by every stage, and is not asked about.
    fn keeps_whole(&self, record: &Self::TransformationRecord, predicate: &str) -> bool {
        let _ = (record, predicate);
        false
    }
}

/// A stage without the type of its record, as a stage list and the pipeline hold it.
pub(crate) trait ErasedTransformation: Send + Sync {
    /// Returns the stage's unique name.
    fn name(&self) -> &'static str;

    /// Returns the names of the stages that must have run before this one.
    fn requires(&self) -> &'static [&'static str];

    /// Rewrites the program through the commit, and returns the record of what it did.
    fn apply(&self, commit: &mut Commit<'_>) -> Box<dyn Any + Send + Sync>;

    /// Returns a proof over the program that an application wrote
    /// as a proof over the program that it read.
    ///
    /// `record` is the record that the same stage returned from that application.
    fn recover_proof(
        &self,
        record: &(dyn Any + Send + Sync),
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag;

    /// Returns whether the program that an application wrote derives every fact of a
    /// predicate that the program it read derives.
    ///
    /// `record` is the record that the same stage returned from that application.
    fn keeps_whole(&self, record: &(dyn Any + Send + Sync), predicate: &str) -> bool;
}

impl<T> ErasedTransformation for T
where
    T: Transformation,
{
    fn name(&self) -> &'static str {
        Transformation::name(self)
    }

    fn requires(&self) -> &'static [&'static str] {
        Transformation::requires(self)
    }

    fn apply(&self, commit: &mut Commit<'_>) -> Box<dyn Any + Send + Sync> {
        Box::new(Transformation::apply(self, commit))
    }

    fn recover_proof(
        &self,
        record: &(dyn Any + Send + Sync),
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        let record = record
            .downcast_ref()
            .expect("a stage gets the record of its own application");

        Transformation::recover_proof(self, record, proof, context)
    }

    fn keeps_whole(&self, record: &(dyn Any + Send + Sync), predicate: &str) -> bool {
        let record = record
            .downcast_ref()
            .expect("a stage gets the record of its own application");

        Transformation::keeps_whole(self, record, predicate)
    }
}

/// A list of stages, applied in order.
///
/// A stage can be added [before](Self::insert_before) or [after](Self::insert_after)
/// any named stage.
///
/// # Example
///
/// ```
/// use nemo::{
///     diagnostics::Diagnostic,
///     pipeline::{Commit, ProofDag, RecoveryContext, Stages, Transformation},
/// };
///
/// /// A stage that keeps every statement.
/// struct Keep(&'static str);
///
/// impl Transformation for Keep {
///     type TransformationRecord = ();
///
///     fn name(&self) -> &'static str {
///         self.0
///     }
///
///     fn apply(&self, _commit: &mut Commit<'_>) {
///     }
///
///     fn recover_proof(&self, _: &(), proof: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
///         proof.clone()
///     }
/// }
///
/// let mut stages = Stages::new();
/// stages.push(Keep("normalize"));
/// stages.push(Keep("optimize"));
/// stages.insert_before("optimize", Keep("inline"));
/// assert_eq!(stages.names(), ["normalize", "inline", "optimize"]);
/// ```
#[derive(Default, Clone)]
pub struct Stages {
    /// The stages, in application order.
    entries: Vec<Arc<dyn ErasedTransformation>>,
    /// The names that no stage added from now on may have (see [reserve](Self::reserve)).
    reserved: Vec<&'static str>,
}

impl fmt::Debug for Stages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.names()).finish()
    }
}

impl Stages {
    /// Creates an empty stage list.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the stage names, in application order.
    pub fn names(&self) -> Vec<&'static str> {
        self.entries.iter().map(|entry| entry.name()).collect()
    }

    /// Appends a stage.
    ///
    /// # Panics
    ///
    /// Panics if a stage of the list has the stage's name, since a name identifies a stage,
    /// and if the name is reserved, as the names of an engine's own stages are.
    pub fn push(&mut self, stage: impl Transformation + 'static) {
        self.assert_new_name(stage.name());
        self.entries.push(Arc::new(stage));
    }

    /// Inserts a stage directly before the named one.
    ///
    /// # Panics
    ///
    /// Panics if no stage has the name, if a stage has the new stage's name,
    /// and if the new stage's name is reserved.
    /// [names](Self::names) lists the stages.
    pub fn insert_before(&mut self, name: &str, stage: impl Transformation + 'static) {
        self.assert_new_name(stage.name());
        let position = self.position(name);
        self.entries.insert(position, Arc::new(stage));
    }

    /// Inserts a stage directly after the named one.
    ///
    /// # Panics
    ///
    /// Panics if no stage has the name, if a stage has the new stage's name,
    /// and if the new stage's name is reserved.
    /// [names](Self::names) lists the stages.
    pub fn insert_after(&mut self, name: &str, stage: impl Transformation + 'static) {
        self.assert_new_name(stage.name());
        let position = self.position(name);
        self.entries.insert(position + 1, Arc::new(stage));
    }

    /// Removes the stage with the given name, if the list has one.
    ///
    /// A reserved name stays reserved.
    pub fn remove(&mut self, name: &str) {
        self.entries.retain(|stage| stage.name() != name);
    }

    /// Reserves names: no stage added from now on may have one of them.
    ///
    /// The owner of the list reserves the names of its own stages,
    /// by which it tells them from the stages that others add.
    pub(crate) fn reserve(&mut self, names: &[&'static str]) {
        for name in names {
            if !self.reserved.contains(name) {
                self.reserved.push(name);
            }
        }
    }

    /// Returns whether the stages of this list that have a name of `names` are those of
    /// `own`, the same instances.
    pub(crate) fn takes_names_from(&self, own: &Stages, names: &[&'static str]) -> bool {
        self.entries
            .iter()
            .filter(|entry| names.contains(&entry.name()))
            .all(|entry| own.entries.iter().any(|owned| Arc::ptr_eq(owned, entry)))
    }

    /// Returns the stages with `stage` before them.
    ///
    /// The stage is the owner's, so it may have a reserved name.
    ///
    /// # Panics
    ///
    /// Panics if a stage of the list has the stage's name.
    pub(crate) fn preceded_by(&self, stage: impl Transformation + 'static) -> Stages {
        self.assert_absent(stage.name());
        let mut entries: Vec<Arc<dyn ErasedTransformation>> = vec![Arc::new(stage)];
        entries.extend(self.entries.iter().cloned());
        Stages {
            entries,
            reserved: self.reserved.clone(),
        }
    }

    /// Returns the stages, in application order.
    pub(crate) fn entries(&self) -> &[Arc<dyn ErasedTransformation>] {
        &self.entries
    }

    /// Panics if a stage of the list has the given name, or if the name is reserved.
    fn assert_new_name(&self, name: &str) {
        self.assert_absent(name);
        assert!(
            !self.reserved.contains(&name),
            "the stage name `{name}` is reserved for a stage of the list's owner"
        );
    }

    /// Panics if a stage of the list has the given name.
    fn assert_absent(&self, name: &str) {
        assert!(
            !self.entries.iter().any(|entry| entry.name() == name),
            "the stage list has a stage named `{name}` already"
        );
    }

    /// Returns the position of the named stage.
    ///
    /// # Panics
    ///
    /// Panics if no stage has the name.
    fn position(&self, name: &str) -> usize {
        self.entries
            .iter()
            .position(|entry| entry.name() == name)
            .unwrap_or_else(|| panic!("there is no stage named `{name}`: {:?}", self.names()))
    }
}
