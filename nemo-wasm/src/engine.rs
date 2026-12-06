//! The `NemoEngine` class, which loads programs, reasons, and reads the results.

use std::{
    cell::RefCell,
    collections::{HashSet, VecDeque},
    rc::Rc,
};

use js_sys::{Array, Object, Promise, Reflect, Uint8Array};
use serde::Serialize;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

use nemo::{
    diagnostics::render::SourceTexts,
    engine::{
        PredicateCursor, PredicateSelection,
        remote::{Failure, PendingRequest, Progress, RequestId, Response},
    },
    trace::TraceResponse,
    values::{DataValue, TypeSyntax},
};

use crate::{
    diagnostics, fetch,
    program::NemoProgram,
    values::{to_js, to_value},
};

/// A loading method of the engine.
#[derive(Debug, Clone, Copy)]
enum LoadKind {
    /// [Engine::load](nemo::engine::Engine::load).
    Load,
    /// [Engine::extend_program](nemo::engine::Engine::extend_program).
    Extend,
    /// [Engine::replace](nemo::engine::Engine::replace).
    Replace,
}

/// The state that a [NemoEngine] shares with its async methods in progress.
#[derive(Debug, Default)]
pub(crate) struct Inner {
    /// The wrapped engine.
    pub(crate) engine: nemo::engine::Engine,
    /// The texts of the engine's sources, for rendering diagnostics.
    sources: SourceTexts,
    /// Whether an async method is waiting for responses from the network.
    pub(crate) driving: bool,
}

impl Inner {
    /// Returns the `Error` to throw for one diagnostic.
    pub(crate) fn throw(&self, diagnostic: nemo::diagnostics::Diagnostic) -> JsValue {
        diagnostics::throw(vec![diagnostic], &self.sources)
    }

    /// Passes a program to the loading method `kind`,
    /// and returns the error to throw for the diagnostics of a failure.
    ///
    /// With `start_form`, the method's `start_*` form runs,
    /// which sends nothing and returns the requests that it is suspended for.
    /// Otherwise the plain form runs, which fails with [NO_CLIENT](nemo::codes::NO_CLIENT)
    /// if the program needs data from the network, since the engine in the browser has no
    /// client.
    fn with_program_text(
        &mut self,
        name: &str,
        text: String,
        kind: LoadKind,
        start_form: bool,
    ) -> Result<Progress, JsValue> {
        let mut progress = Progress::Done;
        let outcome = self.engine.with_program_text(name, text, |engine, model| {
            if start_form {
                progress = match kind {
                    LoadKind::Load => engine.start_load(model),
                    LoadKind::Extend => engine.start_extend(model),
                    LoadKind::Replace => engine.start_replace(model),
                }?;
                return Ok(());
            }
            match kind {
                LoadKind::Load => engine.load(model),
                LoadKind::Extend => engine.extend_program(model),
                LoadKind::Replace => engine.replace(model),
            }
        });
        // Linking reads the program's modules, so their sources are added before the
        // outcome is rendered against them.
        self.sources.absorb(self.engine.sources());
        outcome
            .map(|()| progress)
            .map_err(|diagnostics| diagnostics::throw(diagnostics, &self.sources))
    }
}

/// The reasoning engine for one program, which loads the program, reasons, and reads the
/// results.
///
/// `reason()` applies the rules until they derive no new facts, the *fixpoint*.
/// A `start` method that needs data from the network is *suspended*: `pendingRequests()`
/// lists what it needs, and `resume()` continues it.
/// A suspended `load`, `extendProgram`, `replace` or `keepPredicates` has changed nothing.
/// The methods are synchronous, so the engine should run in a worker.
/// A method that needs data from the network has an async form, such as `loadAsync`,
/// which fetches the data, and a `start` form, such as `startLoad`,
/// which returns the requests, so that `resume` can receive their responses.
/// A method that may change the engine throws while an async method waits for responses.
/// An error is thrown as an `Error` whose `diagnostics` property lists the diagnostics as
/// plain objects.
#[wasm_bindgen]
#[derive(Debug, Default)]
pub struct NemoEngine {
    /// The engine and its sources, shared with the async methods in progress.
    inner: Rc<RefCell<Inner>>,
}

impl NemoEngine {
    /// Borrows the engine's state, for a method that changes nothing an async method relies
    /// on.
    fn state(&self) -> std::cell::Ref<'_, Inner> {
        self.inner.borrow()
    }

    /// Borrows the engine's state mutably, for a method that may change it.
    ///
    /// Fails while an async method waits for responses, since only that method may pass
    /// them on.
    fn state_mut(&self) -> Result<std::cell::RefMut<'_, Inner>, JsValue> {
        let inner = self.inner.borrow_mut();
        if inner.driving {
            return Err(js_sys::Error::new(
                "the engine is busy: an async method is waiting for responses from the network",
            )
            .into());
        }
        Ok(inner)
    }

    /// Parses the facts given to `trace` or `traceAscii`,
    /// each written with or without its terminating `.`.
    fn trace_facts(inner: &Inner, texts: &[String]) -> Result<Vec<nemo::model::Fact>, JsValue> {
        texts
            .iter()
            .map(|text| {
                nemo::model::Fact::parse_loose(text).map_err(|diagnostic| inner.throw(diagnostic))
            })
            .collect()
    }

    /// Starts the async method that `call` starts, and returns its promise,
    /// which [fetch::drive] settles.
    ///
    /// Fails while another async method waits for responses.
    fn drive(
        &self,
        call: impl FnOnce(&mut Inner) -> Result<Progress, JsValue> + 'static,
    ) -> Result<Promise, JsValue> {
        self.state_mut()?.driving = true;
        let inner = Rc::clone(&self.inner);
        Ok(future_to_promise(async move {
            fetch::drive(inner, call).await.map(|()| JsValue::UNDEFINED)
        }))
    }
}

/// Returns the predicates that the argument of `keepPredicates` selects:
/// a role or an array of names.
///
/// Fails for a string that is not a role, and for anything but a string or an array of
/// strings.
fn selection_of(predicates: &JsValue) -> Result<PredicateSelection, JsValue> {
    let Some(role) = predicates.as_string() else {
        let refusal = || js_sys::Error::new("`keepPredicates` takes a role or an array of names");
        let names = predicates
            .clone()
            .dyn_into::<Array>()
            .map_err(|_| refusal())?;
        let names = names
            .iter()
            .map(|name| name.as_string().ok_or_else(refusal))
            .collect::<Result<_, _>>()?;
        return Ok(PredicateSelection::Named(names));
    };

    match role.as_str() {
        "intensional" => Ok(PredicateSelection::Intensional),
        "extensional" => Ok(PredicateSelection::Extensional),
        "all" => Ok(PredicateSelection::All),
        _ => Err(js_sys::Error::new(&format!(
            "`{role}` is not a role, which is `intensional`, `extensional` or `all`; \
             give predicate names in an array, as [\"{role}\"]"
        ))
        .into()),
    }
}

/// Returns the progress of a method as JavaScript data:
/// `null` if the method is done, and otherwise the requests it is suspended for,
/// in the form of [requests_js].
fn progress_js(progress: Progress) -> Result<JsValue, JsValue> {
    match progress {
        Progress::Done => Ok(JsValue::NULL),
        Progress::Suspended(pending) => requests_js(&pending).map(JsValue::from),
    }
}

/// Returns requests as plain objects.
///
/// Each is `{id, url, method, headers: [[name, value]…], accept, parameters: [[name, value]…],
/// form: [[name, value]…] | null}`, where `id` is a `BigInt` and `accept` may be `null`.
fn requests_js(pending: &[PendingRequest]) -> Result<Array, JsValue> {
    let pairs = |pairs: &[(String, String)]| -> Array {
        pairs
            .iter()
            .map(|(name, value)| {
                JsValue::from(Array::of2(
                    &JsValue::from_str(name),
                    &JsValue::from_str(value),
                ))
            })
            .collect()
    };
    pending
        .iter()
        .map(|pending| {
            let object = Object::new();
            let request = &pending.request;
            let fields: [(&str, JsValue); 7] = [
                ("id", JsValue::from(pending.id.value())),
                ("url", JsValue::from_str(&request.url)),
                ("method", JsValue::from_str(request.method())),
                ("headers", pairs(&request.headers).into()),
                (
                    "accept",
                    request.accept.map_or(JsValue::NULL, JsValue::from_str),
                ),
                ("parameters", pairs(&request.parameters).into()),
                (
                    "form",
                    request
                        .form
                        .as_deref()
                        .map_or(JsValue::NULL, |form| pairs(form).into()),
                ),
            ];
            for (name, value) in fields {
                Reflect::set(&object, &JsValue::from_str(name), &value)?;
            }
            Ok(JsValue::from(object))
        })
        .collect()
}

/// Returns the responses given to `resume`, read from plain objects.
///
/// - `{id, body}` is a response, with a body that is a `Uint8Array` or a string.
/// - `{id, status, message}` is a [Failure], without `status` if no response came.
/// - A failure with `partial: true` is a response that holds only part of the resource,
///   as [Failure::of_partial_response](nemo::engine::remote::Failure::of_partial_response)
///   detects.
///
/// An id is a `BigInt` or an integral, non-negative number.
/// Returns the error to throw for anything else.
fn responses_of(responses: &JsValue) -> Result<Vec<(RequestId, Response)>, JsValue> {
    let invalid = |what: &str| -> JsValue {
        js_sys::Error::new(&format!(
            "`resume` takes an array of `{{id, body}}` or `{{id, status, message}}`: {what}"
        ))
        .into()
    };
    let responses: Array = responses
        .clone()
        .dyn_into()
        .map_err(|_| invalid("not an array"))?;
    responses
        .iter()
        .map(|entry| {
            let id = Reflect::get(&entry, &"id".into())?;
            let id = if id.is_bigint() {
                u64::try_from(id).map_err(|_| invalid("an id out of range"))?
            } else {
                match id.as_f64() {
                    // The engine's ids are far below 2^53, so a number holds them exactly.
                    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    Some(number) if number >= 0.0 && number.fract() == 0.0 => number as u64,
                    _ => return Err(invalid("a response without an id")),
                }
            };
            let body = Reflect::get(&entry, &"body".into())?;
            let response = if body.is_undefined() {
                let message = Reflect::get(&entry, &"message".into())?
                    .as_string()
                    .ok_or_else(|| invalid("a response without a body or a message"))?;
                let status = Reflect::get(&entry, &"status".into())?;
                Err(if status.is_undefined() || status.is_null() {
                    Failure::transport(message)
                } else {
                    match status.as_f64() {
                        // The guard checks that it is an HTTP status, so it fits in a `u16`.
                        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                        Some(number)
                            if (100.0..=599.0).contains(&number) && number.fract() == 0.0 =>
                        {
                            let partial = Reflect::get(&entry, &"partial".into())?.is_truthy();
                            if partial {
                                Failure::partial(number as u16, message)
                            } else {
                                Failure::response(number as u16, message)
                            }
                        }
                        _ => return Err(invalid("a status that is not an HTTP status number")),
                    }
                })
            } else {
                Ok(bytes_of(&body, "resume")?.into())
            };
            Ok((RequestId::from(id), response))
        })
        .collect()
}

/// Checks that each response has an id that `pendingRequests` lists,
/// and that no two responses share an id.
///
/// So `resume` throws where [Engine::resume](nemo::engine::Engine::resume) would panic.
fn check_ids(
    responses: &[(RequestId, Response)],
    pending: &[PendingRequest],
) -> Result<(), JsValue> {
    let mut given = HashSet::new();
    for (id, _) in responses {
        let problem = if !given.insert(*id) {
            format!("two responses under the id {id}")
        } else if !pending.iter().any(|request| request.id == *id) {
            format!("a response under the id {id}, which `pendingRequests` does not list")
        } else {
            continue;
        };
        return Err(js_sys::Error::new(&format!("`resume` was given {problem}")).into());
    }
    Ok(())
}

/// Returns the bytes of a `Uint8Array`, or of a string in UTF-8.
///
/// For anything else, returns the error to throw, which names `method`.
fn bytes_of(content: &JsValue, method: &str) -> Result<Vec<u8>, JsValue> {
    if let Some(text) = content.as_string() {
        Ok(text.into_bytes())
    } else if let Ok(bytes) = content.clone().dyn_into::<Uint8Array>() {
        Ok(bytes.to_vec())
    } else {
        Err(js_sys::Error::new(&format!("`{method}` takes a `Uint8Array` or a string")).into())
    }
}

/// Returns a protocol value as plain JavaScript data.
fn protocol_value(value: &impl Serialize) -> Result<JsValue, JsValue> {
    value
        .serialize(&serde_wasm_bindgen::Serializer::json_compatible())
        .map_err(|error| js_sys::Error::new(&error.to_string()).into())
}

/// Replaces the ids in the JavaScript value of a trace response with the objects they refer
/// to.
///
/// A node's `rule` becomes the rule's object, and its `premises` become the premises' nodes.
/// A traced fact's `node` becomes the node's object.
fn linked(response: &TraceResponse, value: &JsValue) -> Result<(), JsValue> {
    let nodes: Array = Reflect::get(value, &"nodes".into())?.into();
    let rules: Array = Reflect::get(value, &"rules".into())?.into();
    let at = |list: &Array, id: usize| {
        list.get(u32::try_from(id).expect("a response holds fewer than 2^32 nodes and rules"))
    };
    for (node, linked) in response.nodes.iter().zip(nodes.iter()) {
        let Some(derivation) = &node.derivation else {
            continue;
        };
        Reflect::set(&linked, &"rule".into(), &at(&rules, derivation.rule))?;
        let premises: Array = derivation
            .premises
            .iter()
            .map(|&premise| at(&nodes, premise))
            .collect();
        Reflect::set(&linked, &"premises".into(), &premises)?;
    }
    let facts: Array = Reflect::get(value, &"facts".into())?.into();
    for (traced, linked) in response.facts.iter().zip(facts.iter()) {
        if let Some(node) = traced.node {
            Reflect::set(&linked, &"node".into(), &at(&nodes, node))?;
        }
    }
    Ok(())
}

/// Returns a protocol query made from plain JavaScript data, converted through their JSON
/// form.
///
/// Fails if the data cannot be converted to JSON, or if the JSON does not have the query's
/// shape.
fn protocol_query<T: serde::de::DeserializeOwned>(query: &JsValue) -> Result<T, JsValue> {
    let json = js_sys::JSON::stringify(query)
        .map(String::from)
        .map_err(|_| js_sys::Error::new("the query cannot be converted to JSON"))?;
    serde_json::from_str(&json)
        .map_err(|error| js_sys::Error::new(&format!("invalid query: {error}")).into())
}

#[wasm_bindgen]
impl NemoEngine {
    /// Creates an empty engine.
    #[wasm_bindgen(constructor)]
    pub fn new() -> NemoEngine {
        NemoEngine::default()
    }

    /// Adds rows from memory to a predicate that the program declares with `@input`.
    ///
    /// `rows` is an array of rows, each an array of JavaScript values,
    /// which are converted to Nemo values.
    /// Rows given before `load` become input facts with the program's facts, and `load` checks
    /// them as it checks those.
    /// Rows given after it are new facts, and the next `reason()` continues to the new fixpoint.
    /// Throws for a value that does not convert, for a row that the predicate does not accept,
    /// and with code N6202 for a predicate without `@input`.
    #[wasm_bindgen(js_name = "addRows")]
    pub fn add_rows(&mut self, predicate: &str, rows: &JsValue) -> Result<(), JsValue> {
        let rows = rows
            .clone()
            .dyn_into::<Array>()
            .map_err(|_| js_sys::Error::new("`addRows` takes an array of arrays"))?;
        let mut converted: Vec<Vec<DataValue>> = Vec::new();
        for row in rows.iter() {
            let row = row
                .dyn_into::<Array>()
                .map_err(|_| js_sys::Error::new("`addRows` takes an array of arrays"))?;
            converted.push(
                row.iter()
                    .map(|value| to_value(&value))
                    .collect::<Result<_, _>>()?,
            );
        }
        let mut inner = self.state_mut()?;
        inner
            .engine
            .add_rows(predicate, converted)
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Drops the rows given through `addRows` to a predicate that wait for `load`,
    /// and returns whether there were any.
    ///
    /// A failed `load` keeps the rows, and this drops the ones that need correcting.
    /// The rows that `load` accepted are input facts and stay.
    #[wasm_bindgen(js_name = "discardAddedRows")]
    pub fn discard_added_rows(&mut self, predicate: &str) -> Result<bool, JsValue> {
        let mut inner = self.state_mut()?;
        inner
            .engine
            .discard_added_rows(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Provides a resource in memory under `name`.
    ///
    /// An `@import` of a resource with that name reads `content`.
    /// `content` is a `Uint8Array` or a string, and anything else throws.
    #[wasm_bindgen(js_name = "setResource")]
    pub fn set_resource(&mut self, name: &str, content: &JsValue) -> Result<(), JsValue> {
        let bytes = bytes_of(content, "setResource")?;
        self.state_mut()?.engine.set_resource(name, bytes);
        Ok(())
    }

    /// Sets the value of a parameter, which a program declares with `@parameter`.
    ///
    /// `load`, `extendProgram` and `replace`, their `start` and async forms,
    /// and `checkProgram` give the parameter this value in every program that they are given
    /// afterwards, whatever value its declaration states.
    /// The loaded program keeps the values it was loaded with,
    /// so a value set after `load` takes effect with the next `replace`.
    /// `name` is the name of the parameter, with or without its `$`,
    /// and `value` is converted as a value of `addRows` is.
    /// Throws for a value that does not convert, and for a null.
    /// While a value is set for a parameter that a program does not declare,
    /// loading the program throws with code N6006, until `unsetParameter` removes the value.
    #[wasm_bindgen(js_name = "setParameter")]
    pub fn set_parameter(&mut self, name: &str, value: &JsValue) -> Result<(), JsValue> {
        let value = to_value(value)?;
        let term = nemo::model::Term::value(&value)
            .ok_or_else(|| js_sys::Error::new("a null cannot be the value of a parameter"))?;
        self.state_mut()?.engine.set_parameter(name, term);
        Ok(())
    }

    /// Removes the value that `setParameter` set for a parameter,
    /// and returns whether one was set.
    #[wasm_bindgen(js_name = "unsetParameter")]
    pub fn unset_parameter(&mut self, name: &str) -> Result<bool, JsValue> {
        Ok(self.state_mut()?.engine.unset_parameter(name))
    }

    /// Provides the text of a module under `name`, the name with which a `@use` refers to it,
    /// such as `lib::tc`.
    ///
    /// A `@use` of the module then reads this text.
    /// Throws if `name` is not a module name.
    #[wasm_bindgen(js_name = "setModule")]
    pub fn set_module(&mut self, name: &str, text: String) -> Result<(), JsValue> {
        let mut inner = self.state_mut()?;
        inner
            .engine
            .set_module(name, text)
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Makes imports keep every column, including those that no rule reads,
    /// so that a trace names imported facts by all their columns.
    ///
    /// The rows that no rule can use are left out either way,
    /// so an import may still not be kept in full (see `keepPredicates`).
    /// `keepPredicates` keeps every column and row of an import.
    /// Call it before `load`.
    #[wasm_bindgen(js_name = "keepImportColumns")]
    pub fn keep_import_columns(&mut self) -> Result<(), JsValue> {
        self.state_mut()?.engine.keep_import_columns();
        Ok(())
    }

    /// Keeps every fact of the given predicates.
    ///
    /// A predicate is *kept in full* if every one of its facts is stored.
    /// Outputs are kept in full, and so is every predicate that this selects.
    /// The outputs are the predicates that `outputs` returns.
    /// `rows`, `cursor`, `rowCount`, tracing and exports need a predicate that is kept in full.
    /// `predicates` is an array of predicate names, or a role: `"intensional"` selects every
    /// predicate that rules or facts define, `"extensional"` every one that gets its facts
    /// from imports or `addRows`, and `"all"` both. A predicate with the role `"both"` is
    /// selected by either.
    /// A selected import keeps every column and row.
    ///
    /// Each call adds to the predicates, for every program loaded afterwards.
    /// If a program is loaded, the call takes effect for it too:
    /// the selected predicates gain the facts and imports that loading left out,
    /// and the next `reason()` derives the rest.
    /// Throws for a string that is not a role, and for anything but a string or an array of
    /// strings.
    /// With a loaded program, it also throws if the data that it reads has a problem,
    /// and with code N6302 if it needs data from the network.
    /// `keepAsync` fetches that data, and `startKeep` returns the requests for it.
    /// A call that throws selects nothing.
    #[wasm_bindgen(js_name = "keepPredicates")]
    pub fn keep_predicates(&mut self, predicates: &JsValue) -> Result<(), JsValue> {
        let selection = selection_of(predicates)?;
        let mut inner = self.state_mut()?;
        inner
            .engine
            .keep_predicates(selection)
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Selects predicates to keep as `keepPredicates` does,
    /// but returns the requests that it is suspended for, as `startLoad` does.
    ///
    /// The loaded program is unchanged until the method completes,
    /// and `cancelSuspended` withdraws the selection.
    #[wasm_bindgen(js_name = "startKeep")]
    pub fn start_keep(&mut self, predicates: &JsValue) -> Result<JsValue, JsValue> {
        let selection = selection_of(predicates)?;
        let mut inner = self.state_mut()?;
        let progress = inner
            .engine
            .start_keep(selection)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        progress_js(progress)
    }

    /// Selects predicates to keep as `keepPredicates` does,
    /// and fetches the remote resources that a loaded program then reads as `loadAsync` does.
    #[wasm_bindgen(js_name = "keepAsync")]
    pub fn keep_async(&self, predicates: &JsValue) -> Result<Promise, JsValue> {
        let selection = selection_of(predicates)?;
        self.drive(move |inner| {
            inner
                .engine
                .start_keep(selection)
                .map_err(|diagnostic| inner.throw(diagnostic))
        })
    }

    /// Returns the requests of the suspended method that have no response yet,
    /// or an empty array if no method is suspended.
    ///
    /// Each request is a plain object
    /// `{id, url, method, headers: [[name, value]…], accept, parameters: [[name, value]…],
    /// form: [[name, value]…] | null}`, where `id` is a `BigInt` and `accept` may be `null`.
    #[wasm_bindgen(js_name = "pendingRequests")]
    pub fn pending_requests(&self) -> Result<Array, JsValue> {
        requests_js(&self.state().engine.pending_requests())
    }

    /// Continues the suspended method with the responses to its requests.
    ///
    /// `responses` is an array with an entry per response:
    /// - `{id, body}` for a response, with a body that is a `Uint8Array` or a string;
    /// - `{id, status, message}` for a request that got no body,
    ///   without `status` if no response came;
    /// - `{id, status, message, partial: true}` for a successful response that contains only
    ///   part of the result, as a server marks a result that it cut off.
    ///
    /// Returns `null` once the method is done, or the requests that it is suspended for,
    /// as `startLoad` does: those without a response yet, or new ones.
    /// A failure is final, so retry a request before passing its failure in.
    /// A request that was too large for the server (status 413 or 414),
    /// or whose response was partial, comes back as several smaller requests when the query
    /// allows it.
    /// Throws, and passes on no response, for a response with an id that `pendingRequests`
    /// does not list, or for two responses with the same id.
    /// Otherwise it throws what the continued method throws.
    pub fn resume(&mut self, responses: &JsValue) -> Result<JsValue, JsValue> {
        let responses = responses_of(responses)?;
        let mut inner = self.state_mut()?;
        check_ids(&responses, &inner.engine.pending_requests())?;
        let progress = inner
            .engine
            .resume(responses)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        progress_js(progress)
    }

    /// Discards the suspended method, and returns whether there was one.
    ///
    /// A suspended `load`, `extendProgram`, `replace` or `keepPredicates` has changed nothing.
    /// A suspended `reason` stops, and the next `reason()` continues toward the fixpoint.
    /// While a method is suspended, the methods that change the program or its facts,
    /// such as `load` and `addRows`, throw with code N6304.
    /// Throws while an async method waits for responses.
    #[wasm_bindgen(js_name = "cancelSuspended")]
    pub fn cancel_suspended(&mut self) -> Result<bool, JsValue> {
        Ok(self.state_mut()?.engine.cancel_suspended())
    }

    /// Loads a program: its facts and imports become the input facts, and its rules are ready
    /// for `reason()`.
    ///
    /// Throws for a program that does not parse or load,
    /// and with code N6302 if it needs data from the network.
    /// `loadAsync` fetches that data, and `startLoad` returns the requests for it.
    pub fn load(&mut self, program: &NemoProgram) -> Result<(), JsValue> {
        let text = program.text.clone();
        self.state_mut()?
            .with_program_text(&program.name, text, LoadKind::Load, false)
            .map(drop)
    }

    /// Loads a program as `load` does, but returns the requests for the data it needs from
    /// the network instead of throwing.
    ///
    /// Returns `null` once the program is loaded, or the requests that the load is suspended
    /// for, in the form that `pendingRequests` returns, with nothing stored yet.
    /// Pass their responses to `resume`.
    #[wasm_bindgen(js_name = "startLoad")]
    pub fn start_load(&mut self, program: &NemoProgram) -> Result<JsValue, JsValue> {
        let text = program.text.clone();
        let progress =
            self.state_mut()?
                .with_program_text(&program.name, text, LoadKind::Load, true)?;
        progress_js(progress)
    }

    /// Loads a program as `load` does, and fetches its remote resources with the global
    /// `fetch`.
    ///
    /// The promise resolves once the program is loaded, and otherwise rejects with what
    /// `load` throws.
    /// It sends up to five requests at once, and retries a request up to five times if the
    /// server asks to wait (status 429 or 503) or is overloaded (status 502 or 504).
    /// The engine can still be read while requests are out.
    #[wasm_bindgen(js_name = "loadAsync")]
    pub fn load_async(&self, program: &NemoProgram) -> Result<Promise, JsValue> {
        let (name, text) = (program.name.clone(), program.text.clone());
        self.drive(move |inner| inner.with_program_text(&name, text, LoadKind::Load, true))
    }

    /// Extends the loaded program with the statements of `program`.
    ///
    /// The new facts and imports are stored,
    /// and the next `reason()` continues to the new fixpoint.
    /// An extension cannot change what the loaded statements mean,
    /// so a new `@base`, a prefix bound to another IRI, or a parameter declared again throws,
    /// since these need `replace`.
    /// It also throws as `load` does.
    #[wasm_bindgen(js_name = "extendProgram")]
    pub fn extend_program(&mut self, program: &NemoProgram) -> Result<(), JsValue> {
        let text = program.text.clone();
        self.state_mut()?
            .with_program_text(&program.name, text, LoadKind::Extend, false)
            .map(drop)
    }

    /// Extends the loaded program as `extendProgram` does,
    /// but returns the requests that it is suspended for, as `startLoad` does.
    ///
    /// The loaded program is unchanged until the extension completes.
    #[wasm_bindgen(js_name = "startExtend")]
    pub fn start_extend(&mut self, program: &NemoProgram) -> Result<JsValue, JsValue> {
        let text = program.text.clone();
        let progress =
            self.state_mut()?
                .with_program_text(&program.name, text, LoadKind::Extend, true)?;
        progress_js(progress)
    }

    /// Extends the loaded program as `extendProgram` does,
    /// and fetches its remote resources as `loadAsync` does.
    #[wasm_bindgen(js_name = "extendAsync")]
    pub fn extend_async(&self, program: &NemoProgram) -> Result<Promise, JsValue> {
        let (name, text) = (program.name.clone(), program.text.clone());
        self.drive(move |inner| inner.with_program_text(&name, text, LoadKind::Extend, true))
    }

    /// Replaces the loaded program with `program`.
    ///
    /// The engine keeps what the change does not affect.
    /// A fact or an import that both programs have is not read again,
    /// and a rule that both have keeps the facts that it derived.
    /// A predicate that loses a fact, an import or its `@input`, or whose `@declare`
    /// changes, is read anew, and the rows added to it through `addRows` are dropped,
    /// with a warning.
    /// The next `reason()` drops the derived facts that no longer hold,
    /// and continues to the fixpoint of the new program.
    /// Until then, reads still return them.
    /// A changed `@prefix`, `@base`, `@parameter` or `@type` can change the meaning of any
    /// name or value, so every predicate is then read anew and every derived fact dropped.
    /// It throws as `load` does.
    pub fn replace(&mut self, program: &NemoProgram) -> Result<(), JsValue> {
        let text = program.text.clone();
        self.state_mut()?
            .with_program_text(&program.name, text, LoadKind::Replace, false)
            .map(drop)
    }

    /// Replaces the loaded program as `replace` does,
    /// but returns the requests that it is suspended for, as `startLoad` does.
    ///
    /// The loaded program is unchanged until the replacement completes.
    #[wasm_bindgen(js_name = "startReplace")]
    pub fn start_replace(&mut self, program: &NemoProgram) -> Result<JsValue, JsValue> {
        let text = program.text.clone();
        let progress =
            self.state_mut()?
                .with_program_text(&program.name, text, LoadKind::Replace, true)?;
        progress_js(progress)
    }

    /// Replaces the loaded program as `replace` does,
    /// and fetches its remote resources as `loadAsync` does.
    #[wasm_bindgen(js_name = "replaceAsync")]
    pub fn replace_async(&self, program: &NemoProgram) -> Result<Promise, JsValue> {
        let (name, text) = (program.name.clone(), program.text.clone());
        self.drive(move |inner| inner.with_program_text(&name, text, LoadKind::Replace, true))
    }

    /// Drops every fact that reasoning derived,
    /// so that the next `reason()` derives them all again from the input facts.
    ///
    /// The program stays loaded and its input facts stay stored, so no import is read again.
    /// An import with a `where` clause fetches its data again.
    /// Throws if no program is loaded, and with code N6304 while a method is suspended.
    #[wasm_bindgen(js_name = "discardDerivedFacts")]
    pub fn discard_derived_facts(&mut self) -> Result<(), JsValue> {
        let mut inner = self.state_mut()?;
        inner
            .engine
            .discard_derived_facts()
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Checks a program without loading it, and returns its diagnostics as plain objects.
    ///
    /// No data is read and nothing is stored.
    /// Every problem, warnings included, is returned rather than thrown.
    #[wasm_bindgen(js_name = "checkProgram")]
    pub fn check_program(&mut self, program: &NemoProgram) -> Result<JsValue, JsValue> {
        let mut inner = self.state_mut()?;
        let Inner {
            engine, sources, ..
        } = &mut *inner;
        let collected = engine
            .check_program_text(program.name.as_str(), program.text.clone())
            .into_diagnostics();
        sources.absorb(engine.sources());
        let resolved: Vec<diagnostics::Diagnostic> = collected
            .iter()
            .map(|diagnostic| diagnostics::resolve(diagnostic, sources))
            .collect();
        Ok(diagnostics::to_js(&resolved))
    }

    /// Reasons to the fixpoint: it applies the rules until they derive no new facts.
    ///
    /// The call is synchronous and returns when the fixpoint is reached.
    /// If it needs data from the network, it throws with code N6302.
    /// `reasonAsync` fetches that data, and `startReason` returns the requests for it.
    pub fn reason(&mut self) -> Result<(), JsValue> {
        let mut inner = self.state_mut()?;
        inner
            .engine
            .reason()
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Reasons as `reason` does, but returns the requests for the data that it needs from the
    /// network instead of throwing.
    ///
    /// Returns `null` at the fixpoint, or the requests that reasoning is suspended for,
    /// as `startLoad` does.
    /// Passing their responses to `resume` continues reasoning where it stopped.
    #[wasm_bindgen(js_name = "startReason")]
    pub fn start_reason(&mut self) -> Result<JsValue, JsValue> {
        let mut inner = self.state_mut()?;
        let progress = inner
            .engine
            .start_reason()
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        progress_js(progress)
    }

    /// Reasons as `reason` does, and fetches the data that it needs from the network as
    /// `loadAsync` does.
    ///
    /// The promise resolves at the fixpoint, and otherwise rejects with what `reason` throws.
    #[wasm_bindgen(js_name = "reasonAsync")]
    pub fn reason_async(&self) -> Result<Promise, JsValue> {
        self.drive(|inner| {
            inner
                .engine
                .start_reason()
                .map_err(|diagnostic| inner.throw(diagnostic))
        })
    }

    /// Traces facts, and returns the trace response as a plain object.
    ///
    /// `facts` is an array of facts as strings, such as `"reach(a, b)"`,
    /// and the terminating `.` may be left out.
    /// The response lists, for each fact, its node if the fact holds,
    /// and the nodes of the derivations.
    /// A node's `rule` is the object of its rule, and its `premises` are the nodes of its
    /// premises, so a derivation can be walked like a tree,
    /// and a fact that several derivations use is one object.
    /// Throws for a text that is not a fact, or if the facts cannot be traced,
    /// for example while the engine holds updates that `reason()` has not processed.
    pub fn trace(&mut self, facts: Vec<String>) -> Result<JsValue, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let facts = Self::trace_facts(&inner, &facts)?;
        let response = inner
            .engine
            .trace(&facts)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        let value = protocol_value(&response)?;
        linked(&response, &value)?;
        Ok(value)
    }

    /// Traces facts as `trace` does, and returns the response as ASCII proof trees.
    #[wasm_bindgen(js_name = "traceAscii")]
    pub fn trace_ascii(&mut self, facts: Vec<String>) -> Result<String, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let facts = Self::trace_facts(&inner, &facts)?;
        let response = inner
            .engine
            .trace(&facts)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(response.ascii())
    }

    /// Answers a `treeForTable` query, as the explanation view of the Nemo web application
    /// sends it, given as a plain object.
    ///
    /// The response, also a plain object, contains the facts that the query selects,
    /// with their derivations expanded.
    /// The query and the response use the web application's camelCase keys.
    /// Throws for a query that does not have the shape the web application sends,
    /// or that the engine cannot answer.
    #[wasm_bindgen(js_name = "treeForTable")]
    pub fn tree_for_table(&mut self, query: JsValue) -> Result<JsValue, JsValue> {
        let query = protocol_query(&query)?;
        let mut inner = self.inner.borrow_mut();
        let response = inner
            .engine
            .tree_for_table(query)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        protocol_value(&response)
    }

    /// Answers a `tableEntriesForTreeNodes` query, as the explanation view of the Nemo web
    /// application sends it, given as a plain object.
    ///
    /// The response is an array of plain objects, one for each node of the tree that the
    /// query describes, with the node's facts, parents before children.
    /// The query and the response use the web application's camelCase keys.
    /// Throws as `treeForTable` does.
    #[wasm_bindgen(js_name = "tableEntriesForTreeNodes")]
    pub fn table_entries_for_tree_nodes(&mut self, query: JsValue) -> Result<JsValue, JsValue> {
        let query = protocol_query(&query)?;
        let mut inner = self.inner.borrow_mut();
        let response = inner
            .engine
            .table_entries_for_tree_nodes(query)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        protocol_value(&response)
    }

    /// Returns the rule with the number `id`, by which traces and queries refer to it,
    /// or `undefined` if no rule has that number.
    ///
    /// The number is the position of the rule's statement in the written program, counted
    /// from 0.
    /// A rule is a rule statement or an import with a `where` clause.
    /// The rule is `{rule, text, name?, source?: {file, start, end, line, column}, instances?}`:
    /// its number, its text as written, its `#[name]`, where it is written, and, for a rule of
    /// a module, the `@use` directives through which the module is used, outermost first,
    /// each `{text, source?}`.
    #[wasm_bindgen(js_name = "writtenRule")]
    pub fn written_rule(&self, id: usize) -> Result<JsValue, JsValue> {
        match self.state().engine.written_rule(id) {
            Some(rule) => protocol_value(&rule),
            None => Ok(JsValue::UNDEFINED),
        }
    }

    /// Returns the rows of a predicate, as an array of arrays of converted values.
    ///
    /// For large results, read them chunk by chunk through `cursor` and `readChunk` instead.
    /// Throws for a predicate that the program does not have,
    /// or that is not kept in full (see `keepPredicates`).
    pub fn rows(&mut self, predicate: &str) -> Result<Array, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let rows = inner
            .engine
            .rows(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                JsValue::from(
                    row.iter()
                        .map(|value| to_js(value.as_ref()))
                        .collect::<Array>(),
                )
            })
            .collect())
    }

    /// Opens a `NemoCursor` over a predicate's rows, which `readChunk` reads.
    ///
    /// Throws as `rows` does.
    pub fn cursor(&self, predicate: &str) -> Result<NemoCursor, JsValue> {
        let inner = self.state();
        let cursor = inner
            .engine
            .cursor(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(NemoCursor {
            cursor,
            buffered: VecDeque::new(),
        })
    }

    /// Returns the next rows of a cursor, or an empty array once all rows have been read.
    ///
    /// At most `budget` rows are returned, or 65536 without a budget.
    /// A row is a plain object `{entryId, values, terms}`, with the row's entry id, the number
    /// by which the explanation view's queries select the row,
    /// its values converted to JavaScript values, and the same values in Nemo syntax.
    #[wasm_bindgen(js_name = "readChunk")]
    pub fn read_chunk(
        &mut self,
        cursor: &mut NemoCursor,
        budget: Option<usize>,
    ) -> Result<Array, JsValue> {
        let budget = budget.unwrap_or(PredicateCursor::BUDGET);
        if cursor.buffered.is_empty() && !cursor.cursor.is_done() {
            let mut inner = self.inner.borrow_mut();
            let chunk = inner
                .engine
                .read_chunk(&mut cursor.cursor, budget)
                .map_err(|diagnostic| inner.throw(diagnostic))?;
            cursor.buffered.extend(chunk.rows());
        }
        let rows = Array::new();
        let budget = u32::try_from(budget).unwrap_or(u32::MAX);
        while rows.length() < budget {
            let entry = cursor.position();
            let Some(row) = cursor.buffered.pop_front() else {
                break;
            };
            rows.push(&row_object(entry, &row)?);
        }
        Ok(rows)
    }

    /// Returns the number of rows of a predicate.
    ///
    /// Throws as `rows` does.
    #[wasm_bindgen(js_name = "rowCount")]
    pub fn row_count(&self, predicate: &str) -> Result<usize, JsValue> {
        let inner = self.state();
        inner
            .engine
            .row_count(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Returns the program's outputs.
    ///
    /// They are the predicates that the program declares `@output` or exports,
    /// in declaration order.
    /// If it declares neither, they are the predicates that its rules and facts define,
    /// sorted by name.
    pub fn outputs(&self) -> Array {
        self.state()
            .engine
            .outputs()
            .iter()
            .map(|name| JsValue::from_str(name))
            .collect()
    }

    /// Returns every predicate of the program, sorted by name,
    /// as `[name, arguments, role]` triples, where `arguments` is the number of the
    /// predicate's arguments.
    ///
    /// The role is `"intensional"` for a predicate that only rules and facts define,
    /// `"both"` for one that rules or facts define and that can also get facts from imports
    /// or an `@input`, and `"extensional"` for any other.
    pub fn predicates(&self) -> Array {
        self.state()
            .engine
            .predicates()
            .into_iter()
            .map(|info| {
                JsValue::from(Array::of3(
                    &JsValue::from_str(&info.name),
                    &JsValue::from_f64(info.arity as f64),
                    &JsValue::from_str(info.role.name()),
                ))
            })
            .collect()
    }

    /// Returns the inferred types of a predicate's arguments, each written as in a type
    /// declaration, such as `int`.
    ///
    /// Returns `undefined` for a predicate that the program never used,
    /// or that is not kept in full (see `keepPredicates`).
    #[wasm_bindgen(js_name = "columnTypes")]
    pub fn column_types(&self, predicate: &str) -> Option<Vec<String>> {
        self.state().engine.column_types(predicate).map(|types| {
            types
                .iter()
                .map(|datatype| TypeSyntax::of(datatype).to_string())
                .collect()
        })
    }

    /// Serializes the program's exports.
    ///
    /// Returns an object that maps the file name of each export to its content as a
    /// `Uint8Array`, which is compressed if the export says so.
    #[wasm_bindgen(js_name = "exportFiles")]
    pub fn export_files(&mut self) -> Result<Object, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let specs = inner.engine.exports().to_vec();
        let tables = Object::new();
        for spec in specs {
            let bytes = inner
                .engine
                .export_bytes(&spec)
                .map_err(|diagnostic| inner.throw(diagnostic))?;
            let content = Uint8Array::from(bytes.as_slice());
            Reflect::set(&tables, &JsValue::from_str(&spec.file_name()), &content)?;
        }
        Ok(tables)
    }

    /// Serializes one predicate, exported or not, as comma-separated values with each value in
    /// Nemo syntax.
    ///
    /// Returns the bytes, and throws as `rows` does.
    #[wasm_bindgen(js_name = "exportPredicate")]
    pub fn export_predicate(&mut self, predicate: &str) -> Result<Uint8Array, JsValue> {
        let mut inner = self.inner.borrow_mut();
        // A predicate that cannot be read throws here, as it does for `rows`.
        inner
            .engine
            .row_count(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        let spec = nemo::engine::ExportSpec::csv(predicate);
        let bytes = inner
            .engine
            .export_bytes(&spec)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(Uint8Array::from(bytes.as_slice()))
    }

    /// Returns the reports, such as warnings, that the engine has collected while loading and
    /// reasoning, as plain diagnostic objects.
    pub fn reports(&self) -> JsValue {
        let inner = self.state();
        let resolved: Vec<diagnostics::Diagnostic> = inner
            .engine
            .reports()
            .iter()
            .map(|diagnostic| diagnostics::resolve(diagnostic, &inner.sources))
            .collect();
        diagnostics::to_js(&resolved)
    }

    /// Returns the number of input facts: the program's facts, the rows of its imports,
    /// and the rows given through `addRows`.
    #[wasm_bindgen(getter, js_name = "inputFactCount")]
    pub fn input_fact_count(&self) -> usize {
        self.state().engine.input_fact_count()
    }

    /// Returns the number of facts that reasoning added: the derived facts,
    /// and the facts that imports fetched during reasoning.
    #[wasm_bindgen(getter, js_name = "derivedFactCount")]
    pub fn derived_fact_count(&self) -> usize {
        self.state().engine.derived_fact_count()
    }

    /// Returns the number of rule applications performed so far.
    #[wasm_bindgen(getter, js_name = "ruleApplicationCount")]
    pub fn rule_application_count(&self) -> u64 {
        self.state().engine.rule_application_count()
    }

    /// Returns the number of bytes of memory that the engine's facts currently use.
    #[wasm_bindgen(getter, js_name = "memoryBytes")]
    pub fn memory_bytes(&self) -> usize {
        self.state().engine.memory_bytes()
    }
}

/// Returns a cursor row as a plain object `{entryId, values, terms}`,
/// with `entry` as its entry id, its values converted to JavaScript,
/// and its values in Nemo syntax.
fn row_object(entry: usize, row: &[DataValue]) -> Result<JsValue, JsValue> {
    let object = Object::new();
    #[allow(clippy::cast_precision_loss)]
    let entry = JsValue::from_f64(entry as f64);
    let values: Array = row.iter().map(|value| to_js(value.as_ref())).collect();
    let terms: Array = row
        .iter()
        .map(|value| JsValue::from_str(&value.to_string()))
        .collect();
    Reflect::set(&object, &JsValue::from_str("entryId"), &entry)?;
    Reflect::set(&object, &JsValue::from_str("values"), &values)?;
    Reflect::set(&object, &JsValue::from_str("terms"), &terms)?;
    Ok(object.into())
}

/// A cursor over a predicate's rows, which the engine's `readChunk` reads.
#[wasm_bindgen]
#[derive(Debug)]
pub struct NemoCursor {
    /// The engine's cursor.
    cursor: PredicateCursor,
    /// The rows read but not yet returned.
    buffered: VecDeque<Vec<DataValue>>,
}

#[wasm_bindgen]
impl NemoCursor {
    /// Returns the number of rows not yet returned.
    #[wasm_bindgen(getter)]
    pub fn remaining(&self) -> usize {
        self.cursor.remaining() + self.buffered.len()
    }

    /// Returns the position of the next row to return,
    /// which is the entry id by which a query selects that row.
    #[wasm_bindgen(getter)]
    pub fn position(&self) -> usize {
        self.cursor.position() - self.buffered.len()
    }

    /// Returns whether every row has been returned.
    #[wasm_bindgen(getter)]
    pub fn done(&self) -> bool {
        self.cursor.is_done() && self.buffered.is_empty()
    }
}
