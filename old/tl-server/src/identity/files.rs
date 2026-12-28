//! The stored files a limited token may open: those it uploaded or got in
//! an answer. The bare address of a file does not show which table holds it.
use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use std::{
    collections::{HashSet, VecDeque},
    sync::Mutex,
};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_run::Caller;

/// The newest files of one token that are kept, about 7 MiB.
const KEPT: usize = 1 << 15;

/// By the hash of their content, with which an address starts.
#[derive(Default)]
struct Known {
    files: HashSet<Hash>,
    order: VecDeque<Hash>,
}

pub(crate) fn hash(address: &[u8]) -> Hash {
    address.iter().take(32).map(|byte| format!("{byte:02x}")).collect()
}

/// In the memory of one owner. After a restart a token reads a row again.
#[derive(Default)]
pub(crate) struct Files(Mutex<Map<String, Known>>);

impl Files {
    fn known<T>(&self, f: impl FnOnce(&mut Map<String, Known>) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn learn(&self, caller: &Caller, files: impl IntoIterator<Item = Hash>) {
        if caller.scope.reads_all() {
            return;
        }
        self.known(|tokens| {
            let known = tokens.entry(caller.principal.clone()).or_default();
            for file in files {
                if known.files.insert(file.clone()) {
                    known.order.push_back(file);
                }
                if known.order.len() > KEPT
                    && let Some(oldest) = known.order.pop_front()
                {
                    known.files.remove(&oldest);
                }
            }
        });
    }

    /// The files of an answer, except in columns that the query computed: SQL
    /// can put any address there.
    pub(crate) fn answered(&self, caller: &Caller, batch: &RecordBatch, computed: &Set<String>) {
        let mut files = Vec::new();
        for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            if !computed.contains(field.name()) {
                collect(column, &mut files);
            }
        }
        if !files.is_empty() {
            self.learn(caller, files);
        }
    }

    pub(crate) fn check<'a>(&self, caller: &Caller, files: impl IntoIterator<Item = &'a Hash>) -> Result<()> {
        if caller.scope.reads_all() {
            return Ok(());
        }
        let all = self.known(|tokens| {
            let known = tokens.get(&caller.principal);
            files.into_iter().all(|file| known.is_some_and(|known| known.files.contains(file)))
        });
        if all {
            return Ok(());
        }
        let message = "this token uses a stored file only after it uploaded it or read it from a row. Read the row \
                       again, with the file as a plain column and a name for each computed one";
        Err(Error::PermissionDenied(message.into()))
    }

    pub(super) fn forget(&self, id: &str) {
        self.known(|tokens| tokens.remove(id));
    }
}

fn collect(column: &dyn Array, files: &mut Vec<Hash>) {
    match column.data_type() {
        DataType::FixedSizeBinary(52) => {
            let values = column.as_fixed_size_binary();
            files.extend(values.iter().flatten().map(hash));
        }
        DataType::Struct(_) => column.as_struct().columns().iter().for_each(|child| collect(child, files)),
        DataType::List(_) => {
            column.as_list::<i32>().iter().flatten().for_each(|items| collect(&items, files))
        }
        _ => {}
    }
}
