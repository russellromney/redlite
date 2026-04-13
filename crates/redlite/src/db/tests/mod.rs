// Tests for the db module - organized into separate files by category

mod tests_core;
pub use tests_core::{cleanup_db, temp_db_path};

mod tests_keys;
mod tests_strings;
mod tests_hashes;
mod tests_lists;
mod tests_sets;
mod tests_sorted_sets;
mod tests_server;
mod tests_custom;
mod tests_streams;
mod tests_history_basic;
mod tests_fts_core;
mod tests_fts_search;
mod tests_fts_aggregate;
mod tests_fts_autoindex;
mod tests_fts_enhancements;
mod tests_fts_fuzzy;
mod tests_fts_vector;
mod tests_additional_getex;
mod tests_additional_lists;
mod tests_additional_scan;
mod tests_additional_bitmap;
mod tests_additional_zset_store;
mod tests_json_arrays;
mod tests_json_objects;
mod tests_phase14_6_commands;
mod tests_expiretime_copy_hstrlen;
mod tests_hash_field_ttl;
mod tests_timeseries;
mod tests_list_regressions;
mod tests_json_fixes;
mod tests_probabilistic;
mod tests_shared_connection;
#[cfg(feature = "vectors")]
mod tests_hnsw;
