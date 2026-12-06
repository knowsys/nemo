//! The Nemo rule language and engine.
//!
//! This crate implements the Nemo rule language (its parser and program model)
//! and the engine that loads programs, reasons over them and traces their results.
//! It builds on [`nemo_physical`], which stores and joins the facts, and on [`nemo_io`],
//! which reads and writes files and remote resources,
//! and it is the crate to depend on to use Nemo as a library.
//!
//! The engine sends its requests for remote data through a [client](engine::remote::Client).
//! A new engine uses the HTTP client of the `http` feature, if the crate is built with it,
//! and [set_client](engine::Engine::set_client) replaces the client.
//! The `start_*` methods of the [Engine](engine::Engine) send nothing.
//! They return the pending requests, and [resume](engine::Engine::resume) accepts the responses
//! (see [engine::remote]).

pub(crate) mod analysis;
pub mod codes;

pub mod diagnostics;
pub mod engine;
pub mod model;
pub mod parser;
pub mod pipeline;
pub mod telemetry;
pub mod trace;
pub mod values;

#[cfg(test)]
mod testing;
