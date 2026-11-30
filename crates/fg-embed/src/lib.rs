//! Local mode: the coordinator and node wired in one process over in-memory Link carriers. The
//! first opener of a store hosts; later ones dial its socket. Owner: package A.

use arrow_array::{ArrayRef, RecordBatch};
use fg_link::Faults;
use fg_logic::ir::GraphSpec;
use fg_model::Result;
use fg_model::ids::JobId;
use fg_model::record::JobState;
use fg_model::wire::{Reply, Rpc};
use fg_node::Launcher;
use fg_store::{catalog::Catalog, objstore::Store};
use std::time::Duration;

pub struct Config {
    pub store: Store,
    pub catalog: Catalog,
    pub launchers: Vec<Launcher>,
    pub commit_interval: Duration,
    /// Nodes in this process.
    pub nodes: usize,
}

impl Config {
    pub fn new(_store: Store, _catalog: Catalog) -> Config {
        todo!("A")
    }
}

pub struct Embed {}

impl Embed {
    pub async fn open(_config: Config) -> Result<Embed> {
        todo!("A")
    }
    pub async fn define(&self, _table: &str, _rows: RecordBatch) -> Result<()> {
        todo!("A")
    }
    pub async fn update(&self, _table: &str, _id: &str, _row: RecordBatch) -> Result<()> {
        todo!("A")
    }
    pub async fn sql(&self, _q: &str) -> Result<Vec<RecordBatch>> {
        todo!("A")
    }
    pub async fn get(&self, _table: &str, _column: &str) -> Result<ArrayRef> {
        todo!("A")
    }
    pub async fn run(&self, _g: &GraphSpec) -> Result<JobId> {
        todo!("A")
    }
    pub async fn wait(&self, _job: &JobId) -> Result<JobState> {
        todo!("A")
    }
    pub async fn rpc(&self, _rpc: Rpc, _rows: Vec<RecordBatch>) -> Result<(Reply, Vec<RecordBatch>)> {
        todo!("A")
    }
    /// The faults of the in-process links (MVP 1: the one node's).
    pub fn links(&self) -> Faults {
        todo!("A")
    }
    /// Node `node`'s link faults.
    pub fn faults(&self, _node: usize) -> Faults {
        todo!("A")
    }
}
