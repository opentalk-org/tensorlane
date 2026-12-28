//! Only a fenced PostgreSQL owner may read or replace hosted control records.
//! The catalog never receives bearer tokens, KEKs or unwrapped secret values.
use super::Admin;
use crate::Owner;
use tl_core::{Error, Result, invalid};
use tl_db::{Relation::Authority, Transaction};

pub struct Control<S>(Owner<S>);

impl<S> Admin<'_, S>
where
    Owner<S>: Clone,
{
    /// None unless the catalog is replicated.
    pub fn control(self) -> Option<Control<S>> {
        self.owner.replicated().then(|| Control(self.owner.clone()))
    }
}

const OWNER: &str = "control/identity";
const GRANTS: &str = "control/grant-";
const SECRETS: &str = "control/secrets";

fn write(tx: &dyn Transaction, sealed: &[u8]) -> Result<()> {
    let count: usize = tx.get(Authority, SECRETS)?.unwrap_or(0);
    let chunks = sealed.chunks(1 << 20);
    let n = chunks.len();
    for (i, data) in chunks.enumerate() {
        tx.save(Authority, &format!("{SECRETS}/{i}"), data)?;
    }
    for i in n..count {
        tx.remove(Authority, &format!("{SECRETS}/{i}"))?;
    }
    tx.put(Authority, SECRETS, &n)
}

impl<S> Control<S> {
    /// An owner replacement must prove possession of the externally held bootstrap key.
    pub fn bind(&self, identity: &str, initial: impl FnOnce() -> Result<Option<Vec<u8>>>) -> Result<()> {
        self.0.write(|tx, _| match tx.get::<String>(Authority, OWNER)? {
            Some(saved) if saved != identity => Err(invalid("PostgreSQL authority identity mismatch")),
            Some(_) => Ok(()),
            None => {
                if let Some(sealed) = initial()? {
                    write(tx, &sealed)?;
                }
                tx.put(Authority, OWNER, &identity)
            }
        })
    }

    pub fn owns(&self, identity: &str) -> Result<bool> {
        self.0.read(|tx, _| Ok(tx.get::<String>(Authority, OWNER)?.as_deref() == Some(identity)))
    }

    pub fn verify_backup(&self, proof: &str) -> Result<()> {
        self.0.read(|tx, _| {
            if tx.get::<String>(Authority, "control/recovery")?.as_deref() != Some(proof) {
                return Err(invalid("recovery archive must match the latest verified PostgreSQL export"));
            }
            Ok(())
        })
    }

    pub fn role(&self, id: &str) -> Result<Option<Vec<u8>>> {
        self.0.read(|tx, _| tx.lookup(Authority, &format!("{GRANTS}{id}")))
    }

    pub fn issue(&self, id: &str, role: &[u8]) -> Result<()> {
        self.0.write(|tx, _| {
            tx.save(Authority, &format!("{GRANTS}{id}"), role)?;
            Ok(())
        })
    }

    pub fn visit_grants(&self, mut visit: impl FnMut(&str, Vec<u8>) -> Result<()>) -> Result<()> {
        let mut after = String::new();
        loop {
            let keys = self.0.read(|tx, _| tx.page(Authority, GRANTS, &after))?;
            if keys.is_empty() {
                return Ok(());
            }
            for key in keys {
                let id = &key[GRANTS.len()..];
                visit(id, self.role(id)?.ok_or(Error::PlanStale)?)?;
                after = key;
            }
        }
    }

    pub fn secrets(&self) -> Result<Option<Vec<u8>>> {
        self.0.read(|tx, _| {
            let Some(count) = tx.get::<usize>(Authority, SECRETS)? else { return Ok(None) };
            if count > 80 {
                return Err(invalid("encrypted vault exceeds size limit"));
            }
            let mut sealed = Vec::new();
            for i in 0..count {
                sealed.extend(tx.lookup(Authority, &format!("{SECRETS}/{i}"))?.ok_or(Error::PlanStale)?);
            }
            Ok(Some(sealed))
        })
    }

    pub fn replace_secrets(&self, sealed: &[u8]) -> Result<()> {
        self.0.write(|tx, _| write(tx, sealed))
    }
}
