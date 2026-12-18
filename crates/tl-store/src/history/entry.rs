use super::Entry;
use crate::{
    db::{Transaction, encode},
    pages,
};
use tl_core::{Hash, Result};

impl Entry {
    pub(super) fn save(mut self, tx: &dyn Transaction) -> Result<Hash> {
        let mut bytes = encode(&self)?;
        // A disposable index must never crowd out the immediate edit proof.
        if bytes.len() > pages::MAX_RECORD {
            self.observers.clear();
            if let Some(delta) = &mut self.delta {
                delta.columns.clear();
                delta.projected_groups.clear();
            }
            bytes = encode(&self)?;
        }
        let (key, inserted) = pages::insert_record(tx, &bytes)?;
        if inserted {
            let mut refs = Vec::new();
            for (port, table) in &self.node.tables {
                if let Some(root) = &table.root {
                    refs.push(root.content.clone());
                    if let Some(execution) = &self.node.execution {
                        refs.push(crate::availability::port_id(execution, port));
                    }
                }
            }
            let children = refs.iter().map(String::as_str).collect::<Vec<_>>();
            crate::availability::history(tx, &key, &children)?;
        }
        Ok(key)
    }

    pub(super) fn load(tx: &dyn Transaction, key: &str) -> Result<Self> {
        pages::load_record(tx, key)
    }
}
