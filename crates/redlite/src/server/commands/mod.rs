//! Command handlers for the Redis-compatible server.
//!
//! This module organizes command handlers by category for better maintainability.

mod server;
mod strings;
mod keys;
mod bitmap;
mod string_ops;
mod hashes;
mod lists;
mod sets;
mod sorted_sets;
mod custom;
mod json;
mod fts_search;
mod vectors;
mod geo;
mod streams;
mod bloom;
mod timeseries;
mod transactions;

// Re-export all command handlers (pub(crate) to match handler visibility)
pub(crate) use server::*;
pub(crate) use strings::*;
pub(crate) use keys::*;
pub(crate) use bitmap::*;
pub(crate) use string_ops::*;
pub(crate) use hashes::*;
pub(crate) use lists::*;
pub(crate) use sets::*;
pub(crate) use sorted_sets::*;
pub(crate) use custom::*;
pub(crate) use json::*;
pub(crate) use fts_search::*;
pub(crate) use vectors::*;
pub(crate) use geo::*;
pub(crate) use bloom::*;
pub(crate) use timeseries::*;
pub(crate) use streams::*;
pub(crate) use transactions::*;
