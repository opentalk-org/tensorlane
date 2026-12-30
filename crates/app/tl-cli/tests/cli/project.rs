//! What the host of the server's tests takes from the module of this name there.
use tl_api::SchemaApp;

/// An app that names no tables, so everybody sees it.
pub fn app(name: &str) -> SchemaApp {
    SchemaApp {
        name: name.into(),
        entry: None,
        read: Vec::new(),
        write: Vec::new(),
        actors: Vec::new(),
        secrets: Vec::new(),
        allowed_origins: Vec::new(),
    }
}
