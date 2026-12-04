//! Remote data: the requests of the engine methods that need data from the network,
//! the client that sends them, and the methods suspended until their responses arrive.
//!
//! A method needs data from the network at one point:
//! - A loading method ([load](Engine::load), [extend](Engine::extend),
//!   [reload](Engine::reload)) needs it for its remote imports,
//!   before it registers or stores anything.
//! - [reason](Engine::reason) needs it for the fetches of a bound import, which is an import
//!   with a `where` clause, at the rule application that fetches.
//!
//! The *plain* methods, [load](Engine::load), [extend](Engine::extend),
//! [reload](Engine::reload) and [reason](Engine::reason), send the requests through the
//! engine's [Client] (see [set_client](Engine::set_client)), wait for the responses, and
//! complete.
//! The `start_*` methods, such as [start_load](Engine::start_load), send nothing.
//! They return [Progress::Suspended] with the requests, each under a [RequestId],
//! and the method is then *suspended*.
//! [resume](Engine::resume) accepts the responses under these ids and continues the method.
//! The engine has at most one suspended method.
//! Until it is completed or [discarded](Engine::discard_pending),
//! the methods that would change the program or the stored data are refused.
//!
//! The types of a request and its outcome are re-exported here:
//! the [Request] itself, its [Response], the [Failure] that prevents one,
//! the [Client] trait, and the [Retry] schedule on which a failed request is sent again.

mod pending_request;
mod progress;

pub use self::{
    pending_request::{PendingRequest, RequestId},
    progress::Progress,
};
#[cfg(feature = "http")]
pub use nemo_io::remote::BlockingClient;
pub use nemo_io::remote::{Client, Failure, Request, Response, Retry};

use std::{
    collections::{HashMap, HashSet},
    fmt,
};

use nemo_physical::{diagnostics::Diagnostic, value::DataValue};

use crate::{
    diagnostics::EngineError,
    engine::{Engine, evaluate::reason::SuspendedReasoning, staging::Staged},
    pipeline::{ArenaMark, ReportMark},
};

/// Why requests that the engine sent through its client got no responses.
pub(super) enum Unanswered {
    /// The engine has no client, which this diagnostic reports.
    NoClient(Diagnostic),
    /// The engine's cancel token stopped the wait.
    Cancelled,
}

impl Unanswered {
    /// Returns the diagnostic that reports the failure.
    pub(super) fn diagnostic(self) -> Diagnostic {
        match self {
            Unanswered::NoClient(problem) => problem,
            Unanswered::Cancelled => EngineError::WaitCancelled.diagnostic(),
        }
    }
}

/// A remote resource that a loading method needs: the import that reads it, its name,
/// and the request that fetches it.
#[derive(Debug, Clone)]
pub(super) struct ResourceRequest {
    /// The position of the import's directive among the statements translated.
    ///
    /// The response is passed to the translation under this position.
    pub(super) statement: usize,
    /// The resource name, which diagnostics give.
    ///
    /// It is the name under which [add_resource](Engine::add_resource) would register the
    /// resource's bytes, which are then read without a request.
    pub(super) resource: String,
    /// The request that fetches the resource.
    pub(super) request: Request,
}

/// A remote resource that a loading method fetched: the request, and the response to it.
#[derive(Debug, Clone)]
pub(super) struct FetchedResource {
    /// The request.
    pub(super) request: ResourceRequest,
    /// The response.
    pub(super) response: Response,
}

/// One request of a suspended method: its id, the key by which the method knows it,
/// and its response once given.
#[derive(Debug, Clone)]
pub(super) struct RequestSlot<K> {
    /// The id under which the response is passed.
    pub(super) id: u64,
    /// The request.
    pub(super) request: Request,
    /// The key by which the suspended method knows the request.
    pub(super) key: K,
    /// The response, once given.
    pub(super) response: Option<Response>,
}

/// The requests of a suspended method.
#[derive(Debug, Clone)]
pub(super) struct RequestSlots<K>(pub(super) Vec<RequestSlot<K>>);

impl<K> Default for RequestSlots<K> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<K> RequestSlots<K> {
    /// Adds a request under a fresh id.
    ///
    /// `ids` is the last id given, which this advances.
    pub(super) fn push(&mut self, request: Request, key: K, ids: &mut u64) {
        *ids += 1;
        self.0.push(RequestSlot {
            id: *ids,
            request,
            key,
            response: None,
        });
    }

    /// Returns whether some request has no response yet.
    pub(super) fn has_pending(&self) -> bool {
        self.0.iter().any(|slot| slot.response.is_none())
    }

    /// Returns the requests without a response yet.
    pub(super) fn pending(&self) -> impl Iterator<Item = PendingRequest> + '_ {
        self.0
            .iter()
            .filter(|slot| slot.response.is_none())
            .map(|slot| PendingRequest {
                id: RequestId(slot.id),
                request: slot.request.clone(),
            })
    }

    /// Stores the response to the pending request with the given id, if there is one.
    pub(super) fn respond(&mut self, id: u64, response: Response) {
        if let Some(slot) = self
            .0
            .iter_mut()
            .find(|slot| slot.id == id && slot.response.is_none())
        {
            slot.response = Some(response);
        }
    }
}

/// The loading methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LoadKind {
    /// [load](Engine::load).
    Load,
    /// [extend](Engine::extend).
    Extend,
    /// [reload](Engine::reload).
    Reload,
    /// [keep](Engine::keep), for a loaded program.
    Keep,
}

impl LoadKind {
    /// Returns the name of the loading method.
    pub(super) fn method(self) -> &'static str {
        match self {
            LoadKind::Load => "load",
            LoadKind::Extend => "extend",
            LoadKind::Reload => "reload",
            LoadKind::Keep => "keep",
        }
    }

    /// Returns what the loading method does, in the words of a diagnostic.
    pub(super) fn activity(self) -> &'static str {
        match self {
            LoadKind::Load => "loading",
            LoadKind::Extend => "extending",
            LoadKind::Reload => "reloading",
            LoadKind::Keep => "keeping predicates",
        }
    }

    /// Returns whether the method changes the loaded program and keeps its statements,
    /// which an extension and a `keep` do.
    pub(super) fn keeps_loaded(self) -> bool {
        matches!(self, LoadKind::Extend | LoadKind::Keep)
    }
}

/// Where a loading method began in the pipeline, which is where what it leaves there begins.
#[derive(Debug, Clone, Copy)]
pub(super) struct LoadMarks {
    /// Where the method's reports begin.
    ///
    /// If the method is discarded, its reports are withdrawn.
    pub(super) reports: ReportMark,
    /// Where the reports about the method's program begin,
    /// which is where those of linking it begin if it was linked just before.
    ///
    /// A reload that succeeds drops the reports made before.
    pub(super) program_reports: ReportMark,
    /// The pipeline's arena before the method staged its program.
    ///
    /// If the method fails or is discarded, the statements of its program are removed.
    /// A reload that succeeds removes the statements added before.
    pub(super) statements: ArenaMark,
}

/// The state of a loading method after the pipeline stages ran:
/// its staged program, and the remote resources it fetched and still needs.
///
/// A loading method first validates its program, which stores nothing,
/// and lists the remote resources that its imports ask for.
/// While the method is suspended for them, it is kept as this state,
/// and the engine is as it was before the method.
/// Once every response is in, it validates the program again and stores it,
/// passing each response to the import that asked for it.
#[derive(Debug)]
pub(super) struct SuspendedLoad {
    /// The loading method.
    pub(super) kind: LoadKind,
    /// The program, with the revisions the pipeline made of it.
    pub(super) staged: Staged,
    /// For a reload or a `keep`, the predicates it rebuilds because a stored import does not
    /// cover what the new program reads or keeps of it.
    pub(super) unstable: HashSet<String>,
    /// The remote resources fetched so far, by the position of the import that reads each.
    pub(super) fetched: HashMap<usize, FetchedResource>,
    /// The requests sent, with their responses once given.
    pub(super) slots: RequestSlots<ResourceRequest>,
    /// The imports that ask for the same request as one in a slot,
    /// and receive its response once it arrives.
    pub(super) sharing: Vec<ResourceRequest>,
    /// Whether the method chose the evaluation context of the next run.
    ///
    /// The choice is undone if the method fails or is discarded.
    pub(super) chose_context: bool,
    /// Where the method began in the pipeline.
    pub(super) marks: LoadMarks,
    /// The values of the program's parameters, by name, which the parameter stage put in
    /// their place.
    pub(super) parameters: HashMap<String, DataValue>,
}

impl SuspendedLoad {
    /// Creates the state of a loading method that began at `marks`, before any request.
    pub(super) fn new(
        kind: LoadKind,
        staged: Staged,
        parameters: HashMap<String, DataValue>,
        marks: LoadMarks,
    ) -> Self {
        Self {
            kind,
            staged,
            marks,
            parameters,
            unstable: HashSet::new(),
            fetched: HashMap::new(),
            slots: RequestSlots::default(),
            sharing: Vec::new(),
            chose_context: false,
        }
    }

    /// Returns the requests, among those a validation listed, whose resources have not been
    /// fetched.
    pub(super) fn missing(&self, requests: Vec<ResourceRequest>) -> Vec<ResourceRequest> {
        requests
            .into_iter()
            .filter(|request| !self.fetched.contains_key(&request.statement))
            .collect()
    }

    /// Adds the given requests under fresh ids.
    ///
    /// Each distinct request is sent once.
    /// An import that asks for the same request (URL, form and headers) as one that was
    /// fetched or is pending receives that request's response,
    /// so that imports of one document read the same bytes.
    /// `ids` is the last id given, which this advances.
    pub(super) fn add_requests(&mut self, requests: Vec<ResourceRequest>, ids: &mut u64) {
        for request in requests {
            if let Some(response) = self.response_to(&request) {
                self.fetched
                    .insert(request.statement, FetchedResource { request, response });
            } else if self
                .slots
                .0
                .iter()
                .any(|slot| slot.key.request == request.request)
            {
                self.sharing.push(request);
            } else {
                self.slots.push(request.request.clone(), request, ids);
            }
        }
    }

    /// Returns the response fetched for the same request as the given one, if there is one.
    fn response_to(&self, request: &ResourceRequest) -> Option<Response> {
        self.fetched
            .values()
            .find(|fetched| fetched.request.request == request.request)
            .map(|fetched| fetched.response.clone())
    }

    /// Moves the responses given so far to the fetched resources,
    /// and keeps the requests without a response pending.
    pub(super) fn take_responses(&mut self) {
        let slots = std::mem::take(&mut self.slots.0);
        for slot in slots {
            match slot.response {
                Some(response) => {
                    self.fetched.insert(
                        slot.key.statement,
                        FetchedResource {
                            request: slot.key,
                            response,
                        },
                    );
                }
                None => self.slots.0.push(slot),
            }
        }

        for request in std::mem::take(&mut self.sharing) {
            match self.response_to(&request) {
                Some(response) => {
                    self.fetched
                        .insert(request.statement, FetchedResource { request, response });
                }
                None => self.sharing.push(request),
            }
        }
    }
}

/// A method suspended for data from the network.
// An engine has at most one, so the size difference costs nothing worth a box.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub(in crate::engine) enum Suspension {
    /// A suspended loading method, with its staged program.
    Load(SuspendedLoad),
    /// A run suspended in the rule application of a bound import.
    Reason(SuspendedReasoning),
}

impl Suspension {
    /// Returns the requests without a response yet.
    pub(in crate::engine) fn pending(&self) -> Vec<PendingRequest> {
        match self {
            Suspension::Load(load) => load.slots.pending().collect(),
            Suspension::Reason(reasoning) => reasoning.pending(),
        }
    }

    /// Returns what the suspended method does, in the words of a diagnostic.
    fn activity(&self) -> &'static str {
        match self {
            Suspension::Load(load) => load.kind.activity(),
            Suspension::Reason(_) => "reasoning",
        }
    }

    /// Stores the response to the pending request with the given id, if there is one.
    pub(in crate::engine) fn respond(&mut self, id: u64, response: Response) {
        match self {
            Suspension::Load(load) => load.slots.respond(id, response),
            Suspension::Reason(reasoning) => reasoning.respond(id, response),
        }
    }

    /// Returns whether some request has no response yet.
    pub(in crate::engine) fn has_pending(&self) -> bool {
        match self {
            Suspension::Load(load) => load.slots.has_pending(),
            Suspension::Reason(reasoning) => reasoning.has_pending(),
        }
    }
}

/// The client through which an engine sends the requests of its methods, if it has one.
pub(super) struct ClientSlot(pub(super) Option<Box<dyn Client + Send>>);

impl Default for ClientSlot {
    /// Returns the HTTP client in a build with the `http` feature, and no client otherwise.
    fn default() -> Self {
        #[cfg(feature = "http")]
        return Self(Some(Box::new(BlockingClient::default())));

        #[cfg(not(feature = "http"))]
        Self(None)
    }
}

impl fmt::Debug for ClientSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "ClientSlot(Some(..))"
        } else {
            "ClientSlot(None)"
        })
    }
}

impl Engine {
    /// Fails if a method is suspended for data from the network.
    ///
    /// `refused` says what the method that calls this does, in the words of a diagnostic,
    /// as `reloading` or `giving facts`.
    /// The diagnostic names no method, since the frontends name their methods differently.
    /// The calling method would change the program or the stored data, or run a program of
    /// its own.
    pub(super) fn refuse_while_suspended(&self, refused: &str) -> Result<(), Diagnostic> {
        let Some(suspension) = &self.suspension else {
            return Ok(());
        };

        Err(EngineError::MethodSuspended {
            refused: refused.to_owned(),
            suspended: suspension.activity().to_owned(),
            count: suspension.pending().len().into(),
        }
        .diagnostic())
    }

    /// Passes the responses to the suspended method,
    /// and continues the method once every request it sent has a response.
    ///
    /// # Panics
    ///
    /// Panics if a response is given under an id that [pending](Engine::pending) does not
    /// list, or two responses under one id.
    pub(super) fn pass_responses(
        &mut self,
        responses: impl IntoIterator<Item = (RequestId, Response)>,
    ) -> Result<Progress, Diagnostic> {
        let responses: Vec<(RequestId, Response)> = responses.into_iter().collect();
        let pending: HashSet<RequestId> = self
            .suspension
            .as_ref()
            .map_or_else(Vec::new, Suspension::pending)
            .into_iter()
            .map(|pending| pending.id)
            .collect();
        let mut given = HashSet::new();
        for (id, _) in &responses {
            assert!(
                given.insert(*id),
                "`resume` was given two responses under the id {id}"
            );
            assert!(
                pending.contains(id),
                "`resume` was given a response under the id {id}, which `pending()` does not list"
            );
        }

        let Some(suspension) = self.suspension.as_mut() else {
            return Ok(Progress::Done);
        };

        for (id, response) in responses {
            suspension.respond(id.0, response);
        }

        if suspension.has_pending() {
            return Ok(Progress::Suspended(self.pending()));
        }

        self.resume_suspended()
    }

    /// Completes a method by sending the requests it is suspended for through the engine's
    /// client, until it is done.
    ///
    /// `progress` is what the `start_*` form of the method returned.
    /// Without a client, the suspended method is discarded, and this fails.
    /// If the engine's cancel token stops the wait for the client, this fails as cancelled.
    /// A suspended loading method is then discarded, having changed nothing,
    /// and a suspended run stays suspended, for the next [reason](Engine::reason) to continue.
    pub(super) fn complete(
        &mut self,
        progress: Result<Progress, Diagnostic>,
    ) -> Result<(), Diagnostic> {
        let mut progress = progress?;
        loop {
            let Progress::Suspended(pending) = progress else {
                return Ok(());
            };

            let responses = match self.fetch_with_client(pending) {
                Ok(responses) => responses,
                Err(Unanswered::NoClient(problem)) => {
                    self.abandon();
                    return Err(problem);
                }
                Err(Unanswered::Cancelled) => {
                    if matches!(self.suspension, Some(Suspension::Load(_))) {
                        self.abandon();
                    }

                    return Err(EngineError::WaitCancelled.diagnostic());
                }
            };
            progress = self.pass_responses(responses)?;
        }
    }

    /// Sends requests through the engine's client, and returns a response for each.
    ///
    /// # Errors
    ///
    /// Fails if the engine has no client, or if the engine's cancel token stops the wait.
    pub(super) fn fetch_with_client(
        &self,
        pending: Vec<PendingRequest>,
    ) -> Result<Vec<(RequestId, Response)>, Unanswered> {
        let (ids, requests): (Vec<RequestId>, Vec<Request>) = pending
            .into_iter()
            .map(|pending| (pending.id, pending.request))
            .unzip();
        let token = self.settings.cancel.clone();
        let Some(client) = &self.settings.client.0 else {
            return Err(Unanswered::NoClient(
                EngineError::NoClient {
                    count: requests.len().into(),
                    first: requests
                        .first()
                        .map(|request| request.url.clone())
                        .unwrap_or_default(),
                }
                .diagnostic(),
            ));
        };
        let Some(responses) = client.fetch_all(&requests, &|| token.is_cancelled()) else {
            return Err(Unanswered::Cancelled);
        };

        // If the client gives fewer responses than requests, the rest fail,
        // rather than be sent again forever.
        let mut responses = responses.into_iter();
        Ok(ids
            .into_iter()
            .map(|id| {
                let response = responses.next().unwrap_or_else(|| {
                    Err(Failure::transport(
                        "the client gave no response to the request",
                    ))
                });
                (id, response)
            })
            .collect())
    }

    /// Continues the suspended method with the responses given, if a method is suspended.
    pub(in crate::engine) fn resume_suspended(&mut self) -> Result<Progress, Diagnostic> {
        match self.suspension.take() {
            None => Ok(Progress::Done),
            Some(Suspension::Load(load)) => {
                let chose = load.chose_context;
                let reports = self.pipeline.mark_reports();
                let outcome = self.continue_loading(load, reports);
                self.settle_context(chose, &outcome);
                outcome
            }
            Some(suspension @ Suspension::Reason(_)) => {
                self.suspension = Some(suspension);
                self.reason_until_suspended()
            }
        }
    }

    /// Discards the suspended method, if any, with its requests and their responses.
    ///
    /// A suspended loading method withdraws its reports, removes the statements of its program
    /// from the pipeline, and undoes its choice of the evaluation context.
    /// A suspended `keep` also withdraws its selection.
    /// A suspended run ends as a cancelled one does, and reports what its fetches skipped.
    pub(super) fn abandon(&mut self) {
        let load = match self.suspension.take() {
            Some(Suspension::Load(load)) => load,
            Some(Suspension::Reason(_)) => {
                self.end_discarded_run();
                return;
            }
            None => return,
        };
        if load.chose_context {
            self.run.next_context = None;
        }

        self.pipeline.take_reports(load.marks.reports);
        self.pipeline.rewind(load.marks.statements);
        self.withdraw_selection(load.kind);
    }

    /// Records a suspended method, and returns [Progress::Suspended] with the requests it is
    /// suspended for.
    pub(super) fn suspend(&mut self, suspension: Suspension) -> Progress {
        self.suspension = Some(suspension);
        Progress::Suspended(self.pending())
    }
}
