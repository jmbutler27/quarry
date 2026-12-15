//! Quarry: a serverless search engine over object storage. Producers commit
//! transactions, a builder turns them into immutable segments and epochs, and queries
//! read an epoch's segments straight from storage.

pub mod build;
pub mod cache;
pub mod clock;
pub mod engine;
pub mod errors;
pub mod formats;
pub mod gc;
pub mod ids;
pub mod js_math;
pub mod manifest;
pub mod metrics;
pub mod mirror;
pub mod producer;
pub mod query;
pub mod schema;
pub mod servers;
pub mod storage;
pub mod synonyms;
pub mod testing;
