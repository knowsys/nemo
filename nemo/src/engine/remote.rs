//! Remote data: the requests of a run that needs data from the network,
//! the client that sends them, and the run suspended until their responses arrive.
//!
//! A run needs data from the network at two points:
//! - before it applies any rule, for the remote imports that no run has read yet;
//! - at the rule application of an import with a `where` clause, for its fetches.
//!
//! [reason](Engine::reason) sends the requests through the engine's [Client]
//! (see [set_client](Engine::set_client)), waits for the responses, and continues.
//! [start_reason](Engine::start_reason) sends nothing.
//! It returns [Progress::Suspended] with the requests, each under a [RequestId],
//! and the run is then *suspended*.
//! [resume](Engine::resume) accepts the responses under these ids and continues the run.
//! Until the run is completed or [cancelled](Engine::cancel_suspended),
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

use std::{collections::HashSet, fmt};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        evaluate::{read::SuspendedRead, reason::SuspendedReasoning},
    },
};

/// Why requests that the engine sent through its client got no responses.
pub(super) enum Unanswered {
    /// The engine has no client, which this diagnostic reports.
    NoClient(Diagnostic),
    /// The engine's cancel token stopped the wait.
    Cancelled,
}

/// A remote resource that a run needs before it applies any rule: the import that reads it,
/// its name, and the request that fetches it.
#[derive(Debug, Clone)]
pub(super) struct ResourceRequest {
    /// The position of the import's directive among the statements of the engine's program.
    ///
    /// The import reads the response by this position.
    pub(super) statement: usize,
    /// The resource name, which diagnostics give.
    ///
    /// It is the name under which [set_resource](Engine::set_resource) would register the
    /// resource's bytes, which are then read without a request.
    pub(super) resource: String,
    /// The request that fetches the resource.
    pub(super) request: Request,
}

/// A remote resource that a run fetched: the request, and the response to it.
#[derive(Debug, Clone)]
pub(super) struct FetchedResource {
    /// The request.
    pub(super) request: ResourceRequest,
    /// The response.
    pub(super) response: Response,
}

/// One request of a suspended run: its id, the key by which the run knows it,
/// and its response once given.
#[derive(Debug, Clone)]
pub(super) struct RequestSlot<K> {
    /// The id under which the response is passed.
    pub(super) id: u64,
    /// The request.
    pub(super) request: Request,
    /// The key by which the suspended run knows the request.
    pub(super) key: K,
    /// The response, once given.
    pub(super) response: Option<Response>,
}

/// The requests of a suspended run.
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

/// A run suspended for data from the network.
#[derive(Debug)]
pub(in crate::engine) enum Suspension {
    /// A run suspended before it read its imports.
    Read(SuspendedRead),
    /// A run suspended in the rule application of a bound import.
    Reason(SuspendedReasoning),
}

impl Suspension {
    /// Returns the requests without a response yet.
    pub(in crate::engine) fn pending(&self) -> Vec<PendingRequest> {
        match self {
            Suspension::Read(read) => read.slots.pending().collect(),
            Suspension::Reason(reasoning) => reasoning.pending(),
        }
    }

    /// Stores the response to the pending request with the given id, if there is one.
    pub(in crate::engine) fn respond(&mut self, id: u64, response: Response) {
        match self {
            Suspension::Read(read) => read.slots.respond(id, response),
            Suspension::Reason(reasoning) => reasoning.respond(id, response),
        }
    }

    /// Returns whether some request has no response yet.
    pub(in crate::engine) fn has_pending(&self) -> bool {
        match self {
            Suspension::Read(read) => read.slots.has_pending(),
            Suspension::Reason(reasoning) => reasoning.has_pending(),
        }
    }
}

/// The client through which an engine sends the requests of its runs, if it has one.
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
    /// Fails if a run is suspended for data from the network.
    ///
    /// `refused` says what the method that calls this does, in the words of a diagnostic,
    /// as `setting the program` or `giving facts`.
    /// The diagnostic names no method, since the frontends name their methods differently.
    /// The calling method would change the program or the stored data, or run a program of
    /// its own.
    pub(super) fn refuse_while_suspended(&self, refused: &str) -> Result<(), Diagnostic> {
        let Some(suspension) = &self.suspension else {
            return Ok(());
        };

        Err(EngineError::MethodSuspended {
            refused: refused.to_owned(),
            count: suspension.pending().len().into(),
        }
        .diagnostic())
    }

    /// Passes the responses to the suspended run,
    /// and continues the run once every request it sent has a response.
    ///
    /// # Panics
    ///
    /// Panics if a response is given under an id that
    /// [pending_requests](Engine::pending_requests) does not list, or two responses under one id.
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
                "`resume` was given a response under the id {id}, \
                 which `pending_requests()` does not list"
            );
        }

        let Some(suspension) = self.suspension.as_mut() else {
            return Ok(Progress::Done);
        };

        for (id, response) in responses {
            suspension.respond(id.0, response);
        }

        if suspension.has_pending() {
            return Ok(Progress::Suspended(self.pending_requests()));
        }

        self.resume_suspended()
    }

    /// Completes a run by sending the requests it is suspended for through the engine's
    /// client, until it is done.
    ///
    /// `progress` is what [start_reason](Engine::start_reason) returned.
    /// Without a client, the suspended run is discarded, and this fails.
    /// If the engine's cancel token stops the wait for the client, this fails as cancelled,
    /// and the run stays suspended, for the next [reason](Engine::reason) to continue.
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

    /// Continues the suspended run with the responses given, if a run is suspended.
    pub(in crate::engine) fn resume_suspended(&mut self) -> Result<Progress, Diagnostic> {
        if self.suspension.is_none() {
            return Ok(Progress::Done);
        }

        self.reason_until_suspended()
    }

    /// Discards the suspended run, if any, with its requests and their responses.
    ///
    /// A run suspended before it read its imports has read nothing,
    /// and the next run evaluates in its context.
    /// A run suspended in a rule application ends as a cancelled one does,
    /// and reports what its fetches skipped.
    pub(super) fn abandon(&mut self) {
        match self.suspension.take() {
            Some(Suspension::Read(read)) => self.run.next_context = Some(read.context),
            Some(Suspension::Reason(_)) => self.end_discarded_run(),
            None => {}
        }
    }

    /// Records a suspended run, and returns [Progress::Suspended] with the requests it is
    /// suspended for.
    pub(super) fn suspend(&mut self, suspension: Suspension) -> Progress {
        self.suspension = Some(suspension);
        Progress::Suspended(self.pending_requests())
    }
}
