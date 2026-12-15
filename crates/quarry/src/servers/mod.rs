//! What search servers and producers tell each other through storage, under `servers/`:
//! which indexes the servers must hold (docs/server.md#the-warm-list), and what each server
//! has on its disk (docs/server.md#the-server-status).

pub mod status;
pub mod warm_list;

use crate::errors::{QuarryError, Result};
use crate::storage::keys::assert_valid_index_id;

/// Check the name of a list, which follows the rule of index IDs: it is a folder too.
pub fn assert_valid_list(list: &str) -> Result<()> {
   assert_valid_index_id(list).map_err(|_| QuarryError::InvalidRequest(format!("invalid list name: \"{list}\"")))
}
