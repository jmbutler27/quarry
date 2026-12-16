//! Which of an index's objects a host copies to its local replica ahead of its queries
//! (docs/query.md#warming-a-new-worker).

use serde::{Deserialize, Serialize};

use crate::manifest::segment_entry::ObjectRole;

/// Which objects of a warm index to copy.
#[derive(Deserialize, Serialize, Clone, Copy, Default, PartialEq, Eq, Debug)]
#[serde(rename_all = "camelCase")]
pub enum WarmObjects {
   /// Every object a query may read.
   #[default]
   All,

   /// The small objects that every query reads, and the vector objects, which are the
   /// only reads that the memory cache never keeps.
   Vectors,

   /// Nothing: the index is warm no more, and the copies that were pinned for it are
   /// removed.
   None,
}

impl WarmObjects {
   /// The roles of the objects to copy, or `None` for every role.
   pub fn list_roles(self) -> Option<&'static [ObjectRole]> {
      match self {
         WarmObjects::All => None,
         WarmObjects::Vectors => Some(&[ObjectRole::Small, ObjectRole::VectorSignatures, ObjectRole::VectorRows]),
         WarmObjects::None => Some(&[]),
      }
   }
}
