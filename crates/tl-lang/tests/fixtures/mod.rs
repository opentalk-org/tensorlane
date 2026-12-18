use tl_core::{Map, Result};
use tl_graph::Schema;

/// These fixtures have no SQL views. Fail if one reaches the validator.
pub fn no_sql(query: &str, _: &Map<String, Schema>) -> Result<Schema> {
    panic!("unexpected SQL in test fixture: {query}")
}
