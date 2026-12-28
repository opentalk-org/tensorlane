//! Bounded work an owner delegates outside a leased assignment.
use crate::edit::EditInput;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_core::{Hash, Map};
use tl_graph::Schema;
use tl_pack::{Observed, PredicateInput, QueryGrants};
use tl_work::{ReadBinding, Scan, SliceAction};

#[derive(Serialize, Deserialize)]
pub enum RemoteTask {
    Edit(Box<EditInput>),
    Select(Box<MaskGrant>),
    Repack(tl_pack::PackCopy),
    Sample(String, String),
}

#[derive(Serialize, Deserialize)]
pub struct MaskGrant {
    pub port: String,
    pub alias: String,
    pub actions: Vec<SliceAction>,
    pub root: Hash,
    pub schema: Schema,
    pub fields: Schema,
    pub projection: Vec<usize>,
    pub grants: QueryGrants,
    pub archived: Option<(Map<String, ReadBinding>, QueryGrants)>,
}

impl MaskGrant {
    pub fn input(&mut self) -> PredicateInput {
        let frames = self.grants.scan(
            Scan { root: &self.root, schema: &self.schema, projection: &self.projection },
            &Observed::default(),
        );
        let subquery = self.archived.take().map(|(sources, grants)| tl_pack::QueryInputs {
            sources,
            read: Arc::new(move |scan| grants.scan(scan, &Observed::default())),
        });
        PredicateInput { alias: self.alias.clone(), fields: self.fields.clone(), frames, subquery }
    }
}
