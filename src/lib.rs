//! mini-redis library crate.
//!
//! The binary in `main.rs` is a thin CLI wrapper; everything else lives here so
//! integration tests, examples, and benchmarks can start an in-process server
//! and use the RESP parser/encoder directly.

pub mod commands;
pub mod resp;
pub mod server;
pub mod store;
