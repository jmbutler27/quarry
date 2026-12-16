//! Garbage collection: the scheduled job that deletes what no epoch, rollback, running
//! build, or open transaction can still need (docs/garbage-collection.md).

pub mod collect;
pub mod hold;
pub mod notice;
