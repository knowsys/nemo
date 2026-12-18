//! The `NemoEngine` class, which holds a program, reasons, and returns the results.

use std::{cell::RefCell, collections::HashSet, rc::Rc};

use js_sys::{Array, Object, Promise, Reflect, Uint8Array};
use serde::Serialize;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

use nemo::{
    diagnostics::{Severity, render::SourceTexts},
    engine::{
        ExportSpec, PredicateCursor, PredicateSelection,
        remote::{Failure, PendingRequest, Progress, RequestId, Response},
    },
    trace::TraceResponse,
    values::{DataValue, DomainSet, TermPart, Type, TypeSyntax},
};

use crate::{
    diagnostics, fetch,
    program::NemoProgram,
    values::{to_js, to_value},
};

/// The state that a [NemoEngine] shares with its async methods in progress.
#[derive(Debug, Default)]
pub(crate) struct Inner {
    /// The wrapped engine.
    pub(crate) engine: nemo::engine::Engine,
    /// The texts of the engine's sources, for rendering diagnostics.
    sources: SourceTexts,
    /// The engine's program, as `setProgram` was given it.
    program: Option<NemoProgram>,
    /// Whether an async method is waiting for responses from the network.
    pub(crate) driving: bool,
}

impl Inner {
    /// Returns the `Error` to throw for one diagnostic.
    pub(crate) fn throw(&self, diagnostic: nemo::diagnostics::Diagnostic) -> JsValue {
        diagnostics::throw(vec![diagnostic], &self.sources)
    }

    /// Sets the engine's program,
    /// and returns the error to throw for the diagnostics of a failure.
    ///
    /// A program with a text that has a parse error is not set.
    fn set_program(&mut self, program: NemoProgram) -> Result<(), JsValue> {
        let outcome = match program.attach(&mut self.engine) {
            Ok((_, parsing)) if has_error(&parsing) => Err(parsing),
            Ok((model, _)) => self.engine.set_program(model),
            Err(refused) => Err(vec![refused]),
        };
        // Linking reads the program's modules, so their sources are copied before the
        // outcome is rendered against them.
        self.sources.mirror(self.engine.sources());
        match outcome {
            Ok(()) => {
                self.program = Some(program);
                Ok(())
            }
            Err(diagnostics) => Err(diagnostics::throw(diagnostics, &self.sources)),
        }
    }

    /// Runs `call`, which changes a setting of the engine,
    /// and returns the error to throw for its diagnostics.
    fn change_setting<T>(
        &mut self,
        call: impl FnOnce(&mut nemo::engine::Engine) -> Result<T, Vec<nemo::diagnostics::Diagnostic>>,
    ) -> Result<T, JsValue> {
        let outcome = call(&mut self.engine);
        // The engine's sources are copied before the outcome is rendered against them.
        self.sources.mirror(self.engine.sources());
        outcome.map_err(|diagnostics| diagnostics::throw(diagnostics, &self.sources))
    }
}

/// The reasoning engine, which computes the facts that follow from a program.
///
/// `setProgram` gives the engine a program.
/// `reason()` reads the program's imports and applies its rules until no new fact follows,
/// which is the *fixpoint*.
/// `rows` and the other result methods return the facts.
/// The methods are synchronous, so the engine should run in a worker.
/// An error is thrown as an `Error` whose `diagnostics` property lists the diagnostics as
/// plain objects.
///
/// The engine computes only what the program's outputs need, which `outputs` returns.
/// An output is *kept in full*: the engine has every one of its facts.
/// `rows`, tracing and `exportPredicate` throw for a predicate that is not kept in full,
/// and `keepPredicates` selects more predicates to keep in full.
///
/// The program, its facts and the settings can change at any time, also after reasoning.
/// After a change, the results are out of date until the next `reason()`,
/// which computes only what the change requires.
/// A method that throws leaves the engine as it was.
///
/// A program reads the modules that its `@use` directives name when it is *linked*,
/// and only `setProgram` links a program.
/// Until then the engine's program keeps the modules that it has read.
/// A text that `registerResource` or `registerModule` provides and a resource that
/// `unregisterResource` removes take effect when a program is linked next.
/// So a module and the program that uses it change together:
/// provide the module, then set the program.
///
/// For data from the network, `reasonAsync` fetches the data.
/// While it waits for responses, the engine can be read,
/// and the methods that may change it throw.
/// `startReason` returns the requests instead, and reasoning is then *suspended*:
/// `pendingRequests()` lists what it waits for, and `resume()` continues it.
/// While reasoning is suspended, the methods that change the program, its facts or a setting
/// throw with code N6304.
#[wasm_bindgen]
#[derive(Debug)]
pub struct NemoEngine {
    /// The engine and its sources, shared with the async methods in progress.
    inner: Rc<RefCell<Inner>>,
}

impl Default for NemoEngine {
    fn default() -> Self {
        Self::new()
    }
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

/// Returns whether one of the diagnostics is an error.
fn has_error(diagnostics: &[nemo::diagnostics::Diagnostic]) -> bool {
    diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity() == Severity::Error)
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
            "`{role}` is not a role (`intensional`, `extensional` or `all`); to name a \
             predicate, pass an array, as [\"{role}\"]"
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

/// Returns an export as the bindings list and serialize it.
///
/// An export to standard output becomes one without a resource,
/// since the bindings return the content of every export under its file name.
fn with_file(spec: &ExportSpec) -> ExportSpec {
    let mut spec = spec.clone();
    if spec.is_stdout() {
        spec.resource = None;
    }
    spec
}

#[wasm_bindgen]
impl NemoEngine {
    /// Creates an empty engine.
    ///
    /// Every `NOW()` in the engine's programs returns the instant at which the engine was created.
    /// The engine reads no files: an `@import` reads a resource that `registerResource` provided,
    /// or a remote one, and throws with code N5513 for any other,
    /// and a `@use` reads a module that `registerResource` or `registerModule` provided.
    #[wasm_bindgen(constructor)]
    pub fn new() -> NemoEngine {
        let mut inner = Inner::default();
        inner
            .engine
            .forbid_file_access()
            .expect("a new engine is not suspended");

        NemoEngine {
            inner: Rc::new(RefCell::new(inner)),
        }
    }

    /// Adds facts to a predicate that the program declares with `@input`.
    ///
    /// `rows` is an array of rows, each an array of JavaScript values,
    /// which are converted to Nemo values.
    /// Each row holds the values of one fact,
    /// and must fit the predicate as a fact written in the program would.
    /// Rows can be added before `setProgram`, which then checks them.
    /// The rows stay when the program is replaced, until `discardAddedRows` removes them.
    /// Throws for a value that does not convert, for a row that does not fit the predicate,
    /// and with code N6202 for a predicate without `@input`.
    #[wasm_bindgen(js_name = "addRows")]
    pub fn add_rows(
        &mut self,
        predicate: &str,
        #[wasm_bindgen(unchecked_param_type = "Value[][]")] rows: &JsValue,
    ) -> Result<(), JsValue> {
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

    /// Removes the rows that `addRows` added to a predicate, and returns whether there were any.
    ///
    /// The facts that the program states or imports for the predicate stay.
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
    /// An `@import` of a resource with that name reads `content`, a `Uint8Array` or a string.
    /// A name that is no URL is the path of a file, so `./data/p.csv` and `data/p.csv` name
    /// one resource, which an import of `p.csv` reads in a program named `data/main.rls`.
    /// A `@use` reads it as the module whose file has that name: `@use lib::tc` reads the
    /// resource `lib/tc.rls`, and an `@import` in that module reads a resource next to it,
    /// such as `lib/edges.csv`.
    /// Providing a name again replaces its content, and changes nothing if the content is
    /// the same.
    /// The next `reason()` reads the imports of a resource with other content again.
    /// A program reads its modules when it is linked (see `NemoEngine`),
    /// so the engine's program keeps the module text that it has.
    /// Throws if `content` is neither a `Uint8Array` nor a string.
    #[wasm_bindgen(js_name = "registerResource")]
    pub fn register_resource(
        &mut self,
        name: &str,
        #[wasm_bindgen(unchecked_param_type = "Uint8Array | string")] content: &JsValue,
    ) -> Result<(), JsValue> {
        let bytes = bytes_of(content, "registerResource")?;
        self.state_mut()?
            .change_setting(|engine| engine.register_resource(name, bytes))
    }

    /// Removes the resource that `registerResource` provided under `name`,
    /// and returns whether there was one.
    ///
    /// The name is then as one that was never provided:
    /// the next `reason()` reads the imports of the resource again.
    /// It throws with code N5513 for an import of a name that is no URL,
    /// since the engine reads no files.
    /// A program reads its modules when it is linked (see `NemoEngine`),
    /// so the engine's program keeps the module text that it has.
    #[wasm_bindgen(js_name = "unregisterResource")]
    pub fn unregister_resource(&mut self, name: &str) -> Result<bool, JsValue> {
        self.state_mut()?
            .change_setting(|engine| engine.unregister_resource(name))
    }

    /// Sets the value of a parameter that the program declares with `@parameter`.
    ///
    /// The value replaces the one that the declaration states, in the engine's program and in
    /// every program that the engine is given later.
    /// `unsetParameter` removes it.
    /// `name` is the parameter's name, with or without its `$`,
    /// and `value` is converted as a value of `addRows` is.
    /// Throws for a value that does not convert, and for a null.
    /// Throws if the engine's program has a problem with the value,
    /// with code N6006 if it does not declare the parameter.
    /// An engine without a program takes a value for any name,
    /// and a program that does not declare the parameter is then set with the warning N6007,
    /// which `reports` returns.
    #[wasm_bindgen(js_name = "setParameter")]
    pub fn set_parameter(
        &mut self,
        name: &str,
        #[wasm_bindgen(unchecked_param_type = "Value")] value: &JsValue,
    ) -> Result<(), JsValue> {
        let value = to_value(value)?;
        let term = nemo::model::Term::value(&value)
            .ok_or_else(|| js_sys::Error::new("a null cannot be the value of a parameter"))?;
        self.state_mut()?
            .change_setting(|engine| engine.set_parameter(name, term))
    }

    /// Removes the value that `setParameter` set for a parameter,
    /// and returns whether one was set.
    ///
    /// The parameter then has the value that its declaration states.
    /// Throws if the engine's program has a problem without the value,
    /// such as a declaration that states none.
    #[wasm_bindgen(js_name = "unsetParameter")]
    pub fn unset_parameter(&mut self, name: &str) -> Result<bool, JsValue> {
        self.state_mut()?
            .change_setting(|engine| engine.unset_parameter(name))
    }

    /// Provides the text of a module under `name`, the name with which a `@use` refers to it,
    /// such as `lib::tc`.
    ///
    /// A `@use` of the module then reads this text.
    /// Providing a name again replaces its text.
    /// A program reads its modules when it is linked (see `NemoEngine`),
    /// so the engine's program keeps the module text that it has.
    /// Throws if `name` is not a module name.
    #[wasm_bindgen(js_name = "registerModule")]
    pub fn register_module(&mut self, name: &str, text: String) -> Result<(), JsValue> {
        self.state_mut()?.change_setting(|engine| {
            engine
                .register_module(name, text)
                .map_err(|problem| vec![problem])
        })
    }

    /// Makes imports keep every column, also the columns that no rule reads.
    ///
    /// By default, an import leaves out the columns and the rows that no rule can use,
    /// which does not change what the rules derive.
    /// With every column kept, a trace shows an imported fact with all its arguments.
    /// The rows that no rule can use are still left out.
    /// `keepPredicates` keeps an import in full.
    #[wasm_bindgen(js_name = "keepImportColumns")]
    pub fn keep_import_columns(&mut self) -> Result<(), JsValue> {
        self.state_mut()?
            .change_setting(nemo::engine::Engine::keep_import_columns)
    }

    /// Selects predicates to keep in full, as the program's outputs are (see `NemoEngine`).
    ///
    /// A selected predicate can be read, traced and exported even if no output needs it.
    /// `predicates` is an array of predicate names, or a role: `"intensional"` selects every
    /// predicate that rules or facts define, `"extensional"` every one that gets its facts
    /// from imports or `addRows`, and `"all"` both.
    /// A predicate with the role `"both"` is selected by either.
    /// The selection adds to earlier ones, and holds for every program that the engine is given.
    /// Throws for a string that is not a role,
    /// and for anything but a string or an array of strings.
    #[wasm_bindgen(js_name = "keepPredicates")]
    pub fn keep_predicates(
        &mut self,
        #[wasm_bindgen(
            unchecked_param_type = "\"intensional\" | \"extensional\" | \"all\" | string[]"
        )]
        predicates: &JsValue,
    ) -> Result<(), JsValue> {
        let selection = selection_of(predicates)?;
        self.state_mut()?
            .change_setting(|engine| engine.keep_predicates(selection))
    }

    /// Returns the requests that suspended reasoning waits for,
    /// or an empty array if reasoning is not suspended.
    ///
    /// Each request is a plain object
    /// `{id, url, method, headers: [[name, value]…], accept, parameters: [[name, value]…],
    /// form: [[name, value]…] | null}`, where `id` is a `BigInt` and `accept` may be `null`.
    #[wasm_bindgen(
        js_name = "pendingRequests",
        unchecked_return_type = "PendingRequest[]"
    )]
    pub fn pending_requests(&self) -> Result<Array, JsValue> {
        requests_js(&self.state().engine.pending_requests())
    }

    /// Continues suspended reasoning with the responses to its requests.
    ///
    /// `responses` is an array with an entry per response:
    /// - `{id, body}` for a response, with a body that is a `Uint8Array` or a string.
    /// - `{id, status, message}` for a request that got no body,
    ///   without `status` if no response came.
    /// - `{id, status, message, partial: true}` for a successful response that contains only
    ///   part of the result, as a server marks a result that it cut off.
    ///
    /// Returns `null` once reasoning is done, or the requests that it is suspended for,
    /// as `startReason` does: those without a response yet, or new ones.
    /// A failure is final, so retry a request before passing its failure in.
    /// A request that was too large for the server (status 413 or 414),
    /// or whose response was partial, comes back as several smaller requests when the query
    /// allows it.
    /// Throws, and passes on no response, for a response with an id that `pendingRequests`
    /// does not list, or for two responses with the same id.
    /// Otherwise it throws what `startReason` throws.
    #[wasm_bindgen(unchecked_return_type = "PendingRequest[] | null")]
    pub fn resume(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "RequestResponse[]")] responses: &JsValue,
    ) -> Result<JsValue, JsValue> {
        let responses = responses_of(responses)?;
        let mut inner = self.state_mut()?;
        check_ids(&responses, &inner.engine.pending_requests())?;
        let progress = inner
            .engine
            .resume(responses)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        progress_js(progress)
    }

    /// Ends the suspension, if reasoning is suspended, and returns whether it was.
    ///
    /// The pending requests are dropped,
    /// and the next `reason()` continues from the facts that the engine has.
    /// Throws while `reasonAsync` waits for responses.
    #[wasm_bindgen(js_name = "cancelSuspended")]
    pub fn cancel_suspended(&mut self) -> Result<bool, JsValue> {
        Ok(self.state_mut()?.engine.cancel_suspended())
    }

    /// Sets the engine's program, or replaces the one that it has.
    ///
    /// The next `reason()` computes the program's facts.
    /// If the program replaces another, the engine keeps what both programs share:
    /// an import that both have is not read again,
    /// and the next `reason()` computes only what the change requires.
    /// So statements are added to the engine's program by setting
    /// `engine.program().concat(more)`, and removed from it by setting a program without them.
    /// Throws if a text of the program does not parse,
    /// if the program or a module that it uses has a problem,
    /// or if a row added through `addRows` does not fit the program.
    #[wasm_bindgen(js_name = "setProgram")]
    pub fn set_program(&mut self, program: &NemoProgram) -> Result<(), JsValue> {
        self.state_mut()?.set_program(program.clone())
    }

    /// Sets the engine's program from its text, as `setProgram` does for a parsed program.
    ///
    /// Diagnostics refer to the text as `name`, or as `<program>` without a name.
    /// A name with a directory, as `app/main.rls`, places the program in that directory,
    /// where its modules and the relative resources of its imports are looked for.
    /// Throws for a text that does not parse, and otherwise as `setProgram` does.
    #[wasm_bindgen(js_name = "setProgramText")]
    pub fn set_program_text(&mut self, text: String, name: Option<String>) -> Result<(), JsValue> {
        self.state_mut()?
            .set_program(NemoProgram::parse(text, name))
    }

    /// Returns the engine's program as `setProgram` was given it,
    /// or `undefined` for an engine without a program.
    pub fn program(&self) -> Option<NemoProgram> {
        self.state().program.clone()
    }

    /// Discards every derived fact, so that the next `reason()` derives them all again.
    ///
    /// No import is read again, but an import with a `where` clause fetches its data again.
    /// Throws if the engine has no program.
    #[wasm_bindgen(js_name = "discardDerivedFacts")]
    pub fn discard_derived_facts(&mut self) -> Result<(), JsValue> {
        let mut inner = self.state_mut()?;
        inner
            .engine
            .discard_derived_facts()
            .map_err(|diagnostic| inner.throw(diagnostic))
    }

    /// Checks a program without setting it, and returns its diagnostics as plain objects.
    ///
    /// The check finds every problem that `setProgram` would throw,
    /// and returns them with the warnings.
    /// It reads no import and leaves the engine as it was.
    /// It uses the engine's settings and the rows added through `addRows`,
    /// as `setProgram` does.
    /// Every `@module` block of the program is checked, also one that no `@use` names.
    ///
    /// For a program that is not `ok`, a statement that did not parse may be what the
    /// program lacks.
    /// The check then does not report that something is missing that a statement could give,
    /// such as the declaration of a prefix or of a parameter,
    /// or the facts without which a rule can never fire.
    /// Nor does it report a problem with a `@use` of one of the program's `@module` blocks,
    /// or with a name that is read through such a `@use`,
    /// since the block may lack a statement too.
    #[wasm_bindgen(js_name = "checkProgram", unchecked_return_type = "Diagnostic[]")]
    pub fn check_program(&mut self, program: &NemoProgram) -> Result<JsValue, JsValue> {
        let mut inner = self.state_mut()?;
        let Inner {
            engine, sources, ..
        } = &mut *inner;
        let attached = program.attach(engine);
        // The diagnostics of parsing are rendered before the check,
        // after which the engine no longer has a text of which no statement parsed.
        sources.mirror(engine.sources());
        let resolve = |diagnostics: &[nemo::diagnostics::Diagnostic], sources: &SourceTexts| {
            diagnostics
                .iter()
                .map(|diagnostic| diagnostics::resolve(diagnostic, sources))
                .collect::<Vec<_>>()
        };
        let mut resolved = match &attached {
            Ok((_, parsing)) => resolve(parsing, sources),
            Err(refused) => resolve(std::slice::from_ref(refused), sources),
        };
        if let Ok((model, _)) = attached {
            let checked = engine.check_program(model).into_diagnostics();
            sources.mirror(engine.sources());
            resolved.extend(resolve(&checked, sources));
        }
        Ok(diagnostics::to_js(&resolved))
    }

    /// Reads the program's imports and applies its rules until no new fact follows.
    ///
    /// The call is synchronous and returns at the fixpoint.
    /// A later call computes only what changed since.
    /// Each import is read once, so a later call does not read a resource again unless
    /// `registerResource` replaced it or `unregisterResource` removed it.
    /// If the call needs data from the network, it throws with code N6302.
    /// `reasonAsync` fetches that data, and `startReason` returns the requests for it.
    /// It also throws if the engine has no program, if an import cannot be read,
    /// or if a rule application fails.
    /// A call that throws keeps the work that it finished,
    /// and the next `reason()` continues from there.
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
    /// in the form that `pendingRequests` returns.
    /// Passing their responses to `resume` continues it.
    #[wasm_bindgen(
        js_name = "startReason",
        unchecked_return_type = "PendingRequest[] | null"
    )]
    pub fn start_reason(&mut self) -> Result<JsValue, JsValue> {
        let mut inner = self.state_mut()?;
        let progress = inner
            .engine
            .start_reason()
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        progress_js(progress)
    }

    /// Reasons as `reason` does, and fetches the data that it needs from the network with
    /// the global `fetch`.
    ///
    /// The promise resolves at the fixpoint, and otherwise rejects with what `reason` throws.
    /// It sends up to five requests at once, and retries a request up to five times if the
    /// server asks to wait (status 429 or 503) or is overloaded (status 502 or 504).
    /// The engine can still be read while requests are out.
    #[wasm_bindgen(js_name = "reasonAsync", unchecked_return_type = "Promise<void>")]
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
    /// A predicate of a module is named as the program names it, as in
    /// `"closure::reach(1, 2)"`.
    /// The response lists, for each fact, its node if the fact holds,
    /// and the nodes of the derivations.
    /// A node's `rule` is the object of its rule, and its `premises` are the nodes of its
    /// premises, so a derivation can be walked like a tree,
    /// and a fact that several derivations use is one object.
    /// Throws for a text that is not a fact, or if the facts cannot be traced,
    /// for example after a change that `reason()` has not computed yet.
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
    /// Like `trace`, the query reads only the facts that `reason` stored,
    /// and so needs no data from the network.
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
    /// query describes, parents before children.
    /// A node has the facts whose derivations fit the tree.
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
    /// The number is the position of the rule's statement in the program, counted from 0.
    /// A rule is a rule statement or an import with a `where` clause.
    /// The rule is `{rule, text, name?, source?: {file, start, end, line, column}, instances?}`:
    /// its number, its text, its `#[name]`, where it is written, and, for a rule of
    /// a module, the `@use` directives through which the module is used, outermost first,
    /// each `{text, source?}`.
    /// In the text, a predicate of a module is written as in a trace's facts,
    /// as in `closure::reach`.
    #[wasm_bindgen(
        js_name = "writtenRule",
        unchecked_return_type = "WrittenRule | undefined"
    )]
    pub fn written_rule(&self, id: usize) -> Result<JsValue, JsValue> {
        match self.state().engine.written_rule(id) {
            Some(rule) => protocol_value(&rule),
            None => Ok(JsValue::UNDEFINED),
        }
    }

    /// Returns the rows of a predicate, as an array of arrays of converted values.
    ///
    /// For large results, read them chunk by chunk through `cursor` and `readRows` instead.
    /// A predicate whose number of arguments is not known, such as an `@output` that no other
    /// statement names, has no rows.
    /// Throws for a predicate that the program does not have,
    /// or that is not kept in full (see `NemoEngine`).
    #[wasm_bindgen(unchecked_return_type = "Value[][]")]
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

    /// Opens a `NemoCursor` over a predicate's rows, which `readRows` reads.
    ///
    /// Throws as `rows` does.
    pub fn cursor(&self, predicate: &str) -> Result<NemoCursor, JsValue> {
        let inner = self.state();
        let cursor = inner
            .engine
            .cursor(predicate)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(NemoCursor { cursor })
    }

    /// Returns the next `limit` rows of a cursor, or all that are left if they are fewer,
    /// which is an empty array once all rows have been read.
    ///
    /// Without a limit, it returns up to 65536 rows.
    /// A row is a plain object with its `entryId`, the number by which the explanation
    /// view's queries select the row, and its values in the forms that `forms` names:
    /// - `"values"`: converted to JavaScript values;
    /// - `"terms"`: each in Nemo syntax, as one string;
    /// - `"parts"`: each as the parts of its Nemo syntax, an array of
    ///   `{role, type, text, iri?}`, with each IRI abbreviated by the program's `@prefix` and
    ///   `@base` declarations.
    ///   `role` says what the part is in the value that it belongs to (`"content"`,
    ///   `"language"`, `"datatype"`, `"label"` or `"punctuation"`), and `type` is the type of
    ///   that value as `argumentTypes` writes it, such as `"int"` or `"date"`.
    ///   `text` is the part as written, and the content of an IRI, a label and a datatype
    ///   have the `iri` that they name. The texts of a value's parts, one after the other,
    ///   are a term that the program reads back as the value, unless the value contains a
    ///   null.
    ///
    /// Without `forms`, a row has its `values` and `terms`.
    /// Throws for a form of another name.
    // The TypeScript declaration is written by hand, since the type of a row depends on the
    // forms.
    #[wasm_bindgen(js_name = "readRows", skip_typescript)]
    pub fn read_rows(
        &mut self,
        cursor: &mut NemoCursor,
        limit: Option<usize>,
        forms: Option<Vec<String>>,
    ) -> Result<Array, JsValue> {
        let forms = RowForms::of(forms.as_deref())?;
        let limit = limit.unwrap_or(PredicateCursor::DEFAULT_LIMIT);
        let mut inner = self.inner.borrow_mut();
        let first = cursor.cursor.position();
        let chunk = inner
            .engine
            .read_rows(&mut cursor.cursor, limit)
            .map_err(|diagnostic| inner.throw(diagnostic))?;

        chunk
            .rows()
            .enumerate()
            .map(|(index, row)| row_object(&inner.engine, first + index, &row, forms))
            .collect()
    }

    /// Returns the parts of a value written in Nemo syntax, an array of
    /// `{role, type, text, iri?}`,
    /// with each IRI abbreviated by the program's `@prefix` and `@base` declarations,
    /// as the form `"parts"` of `readRows` has them.
    ///
    /// `value` is converted as a value of `addRows` is.
    /// The name of a predicate is an IRI, so `{kind: "iri", value: name}` gives the name as
    /// the program writes it.
    /// Throws for a value that does not convert.
    #[wasm_bindgen(js_name = "termParts", unchecked_return_type = "TermPart[]")]
    pub fn term_parts(
        &self,
        #[wasm_bindgen(unchecked_param_type = "Value")] value: &JsValue,
    ) -> Result<Array, JsValue> {
        let value = to_value(value)?;

        parts_js(&self.state().engine.term_parts(value.as_ref()))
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
    /// If it declares neither, they are the predicates that have rules or facts, sorted by name.
    #[wasm_bindgen(unchecked_return_type = "string[]")]
    pub fn outputs(&self) -> Array {
        self.state()
            .engine
            .outputs()
            .iter()
            .map(|name| JsValue::from_str(name))
            .collect()
    }

    /// Returns the program's predicates, sorted by name,
    /// as `[name, arguments, role]` triples, where `arguments` is the number of the
    /// predicate's arguments.
    ///
    /// The name has the program's `@base` and `@prefix` declarations applied,
    /// and the methods that take a predicate expect it in this form.
    /// The role is `"intensional"` for a predicate that only rules and facts define,
    /// `"both"` for one that rules or facts define and that can also get facts from imports
    /// or an `@input`, and `"extensional"` for any other.
    /// A predicate is listed once its number of arguments is known.
    /// An output that no other statement names has none,
    /// and an imported predicate whose number of arguments only its data shows has one once
    /// `reason()` has read a row of it.
    #[wasm_bindgen(unchecked_return_type = "[string, number, PredicateRole][]")]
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
    /// A type that contains itself is written with an equation,
    /// such as `T where T = nil() | cons(int, T)`.
    ///
    /// Returns `undefined` for a predicate that the program never used,
    /// for one whose number of arguments is not known,
    /// and for one that is not kept in full (see `keepPredicates`).
    #[wasm_bindgen(js_name = "argumentTypes")]
    pub fn argument_types(&self, predicate: &str) -> Option<Vec<String>> {
        let state = self.state();
        let engine = &state.engine;
        engine.argument_types(predicate).map(|types| {
            types
                .iter()
                .map(|datatype| engine.type_text(datatype))
                .collect()
        })
    }

    /// Returns the program's exports, in the order of their `@export` directives,
    /// as `{predicate, fileName}` objects.
    ///
    /// The file name is the `resource` of the directive, or else the predicate and the
    /// extension of the format, as in `person.csv`, with `_` for every character of the
    /// predicate other than a letter, a digit, `.`, `-` or `_`.
    /// The name of an export with gzip compression ends with `.gz`.
    /// An export with an empty `resource`, which elsewhere writes to standard output,
    /// is named as one without a `resource`.
    #[wasm_bindgen(js_name = "exportSpecs", unchecked_return_type = "ExportSpec[]")]
    pub fn export_specs(&self) -> Result<JsValue, JsValue> {
        #[derive(Serialize)]
        struct Export<'a> {
            predicate: &'a str,
            #[serde(rename = "fileName")]
            file_name: String,
        }
        let state = self.state();
        let exports: Vec<Export> = state
            .engine
            .export_specs()
            .iter()
            .map(|spec| Export {
                predicate: &spec.predicate,
                file_name: with_file(spec).file_name(),
            })
            .collect();
        protocol_value(&exports)
    }

    /// Serializes the program's exports.
    ///
    /// Returns an object that maps the file name of each export, as `exportSpecs()` gives it,
    /// to its content as a `Uint8Array`, which is compressed if the export says so.
    /// Of two exports with the same file name, the object has the later one.
    #[wasm_bindgen(
        js_name = "exportFiles",
        unchecked_return_type = "Record<string, Uint8Array>"
    )]
    pub fn export_files(&mut self) -> Result<Object, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let specs: Vec<ExportSpec> = inner.engine.export_specs().iter().map(with_file).collect();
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

    /// Serializes the one of the program's exports that has the given file name.
    ///
    /// Returns what `exportFiles()` has under the name,
    /// and throws for a name that no export has.
    #[wasm_bindgen(js_name = "exportFile")]
    pub fn export_file(&mut self, name: &str) -> Result<Uint8Array, JsValue> {
        let mut inner = self.inner.borrow_mut();
        let spec = inner
            .engine
            .export_specs()
            .iter()
            .rev()
            .map(with_file)
            .find(|spec| spec.file_name() == name)
            .ok_or_else(|| js_sys::Error::new(&format!("no export has the file name `{name}`")))?;
        let bytes = inner
            .engine
            .export_bytes(&spec)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(Uint8Array::from(bytes.as_slice()))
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
        let spec = ExportSpec::csv(predicate);
        let bytes = inner
            .engine
            .export_bytes(&spec)
            .map_err(|diagnostic| inner.throw(diagnostic))?;
        Ok(Uint8Array::from(bytes.as_slice()))
    }

    /// Returns the diagnostics that the methods reported so far,
    /// such as the warnings about the program and its imports, as plain diagnostic objects.
    #[wasm_bindgen(unchecked_return_type = "Diagnostic[]")]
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

    /// Returns the number of evaluation errors of all rule applications, by kind,
    /// as `{kind, count}` objects, where `kind` describes the error, such as
    /// `"division by zero"`. Kinds without errors are left out.
    ///
    /// An *evaluation error* is an operation whose result has no value,
    /// such as a division by zero. The fact that needs the value is not inferred,
    /// and `reports()` has a warning with code N2503 for each predicate and kind after
    /// reasoning.
    #[wasm_bindgen(
        js_name = "evaluationErrorCounts",
        unchecked_return_type = "EvaluationErrorCount[]"
    )]
    pub fn evaluation_error_counts(&self) -> Result<JsValue, JsValue> {
        #[derive(Serialize)]
        struct ErrorCount {
            kind: String,
            count: u64,
        }
        let counts: Vec<ErrorCount> = self
            .state()
            .engine
            .evaluation_error_counts()
            .iter()
            .map(|(kind, count)| ErrorCount {
                kind: kind.to_string(),
                count,
            })
            .collect();
        protocol_value(&counts)
    }

    /// Returns the number of facts that the program was given: the facts that it states,
    /// the rows that its imports read, and the rows added through `addRows`.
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

/// The forms in which `readRows` returns the values of a row.
#[derive(Debug, Clone, Copy)]
struct RowForms {
    /// Whether a row has its values converted to JavaScript values.
    values: bool,
    /// Whether a row has its values in Nemo syntax.
    terms: bool,
    /// Whether a row has its values as the parts of their Nemo syntax.
    parts: bool,
}

impl RowForms {
    /// Returns the forms that the argument of `readRows` names,
    /// which are the values and the terms without an argument.
    ///
    /// Fails for a name that is not a form.
    fn of(names: Option<&[String]>) -> Result<Self, JsValue> {
        let Some(names) = names else {
            return Ok(Self {
                values: true,
                terms: true,
                parts: false,
            });
        };

        let mut forms = Self {
            values: false,
            terms: false,
            parts: false,
        };
        for name in names {
            match name.as_str() {
                "values" => forms.values = true,
                "terms" => forms.terms = true,
                "parts" => forms.parts = true,
                _ => {
                    return Err(js_sys::Error::new(&format!(
                        "`{name}` is not a form of a row (`values`, `terms` or `parts`)"
                    ))
                    .into());
                }
            }
        }

        Ok(forms)
    }
}

/// Returns a cursor row as a plain object with `entry` as its `entryId`,
/// and with its values in each of the given forms.
fn row_object(
    engine: &nemo::engine::Engine,
    entry: usize,
    row: &[DataValue],
    forms: RowForms,
) -> Result<JsValue, JsValue> {
    let object = Object::new();
    let set = |key: &str, value: &JsValue| Reflect::set(&object, &JsValue::from_str(key), value);

    #[allow(clippy::cast_precision_loss)]
    set("entryId", &JsValue::from_f64(entry as f64))?;
    if forms.values {
        let values: Array = row.iter().map(|value| to_js(value.as_ref())).collect();
        set("values", &values)?;
    }
    if forms.terms {
        let terms: Array = row
            .iter()
            .map(|value| JsValue::from_str(&value.to_string()))
            .collect();
        set("terms", &terms)?;
    }
    if forms.parts {
        let parts = row
            .iter()
            .map(|value| parts_js(&engine.term_parts(value.as_ref())).map(JsValue::from))
            .collect::<Result<Array, JsValue>>()?;
        set("parts", &parts)?;
    }

    Ok(object.into())
}

/// Returns the parts of a term as plain objects `{role, type, text, iri?}`.
///
/// The `type` of a part is the name of the type of the value that the part belongs to,
/// as `argumentTypes` writes the type of a column that holds only such values.
fn parts_js(parts: &[TermPart]) -> Result<Array, JsValue> {
    parts
        .iter()
        .map(|part| {
            let object = Object::new();
            let set = |key: &str, value: &str| {
                Reflect::set(&object, &JsValue::from_str(key), &JsValue::from_str(value))
            };
            let datatype = Type::of_domains(DomainSet::of(part.domain));

            set("role", part.role.name())?;
            set("type", &TypeSyntax::of(&datatype).to_string())?;
            set("text", &part.text)?;
            if let Some(iri) = &part.iri {
                set("iri", iri)?;
            }

            Ok(JsValue::from(object))
        })
        .collect()
}

/// A cursor over a predicate's rows, which the engine's `readRows` reads.
#[wasm_bindgen]
#[derive(Debug)]
pub struct NemoCursor {
    /// The engine's cursor.
    cursor: PredicateCursor,
}

#[wasm_bindgen]
impl NemoCursor {
    /// Returns the number of rows not yet returned.
    #[wasm_bindgen(getter)]
    pub fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    /// Returns the position of the next row to return,
    /// which is the entry id by which a query selects that row.
    #[wasm_bindgen(getter)]
    pub fn position(&self) -> usize {
        self.cursor.position()
    }

    /// Returns whether every row has been returned.
    #[wasm_bindgen(getter)]
    pub fn done(&self) -> bool {
        self.cursor.is_done()
    }

    /// Moves the cursor past the next `rows` rows without reading them,
    /// or past all that are left if they are fewer.
    ///
    /// The next `readRows` goes straight to the row after them, however many were skipped,
    /// so a new cursor reads any range of a predicate's rows.
    pub fn skip(&mut self, rows: usize) {
        self.cursor.skip(rows);
    }
}
