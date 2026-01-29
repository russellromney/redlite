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

// Re-export all command handlers
pub use server::*;
pub use strings::*;
pub use keys::*;
pub use bitmap::*;
pub use string_ops::*;
pub use hashes::*;
pub use lists::*;
pub use sets::*;
pub use sorted_sets::*;
pub use custom::*;
pub use json::*;
pub use fts_search::*;
pub use vectors::*;
pub use geo::*;
pub use bloom::*;
pub use timeseries::*;
pub use streams::*;
pub use transactions::*;
