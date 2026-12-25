//! Who still needs a stored table. Versions share tables and blocks, so a
//! withdrawal can free only what every other user has given up as well. Any
//! doubt counts as a user.
use crate::reclaim::protected;
use tl_core::{Error, Map, Result, Set};
use tl_db::{Inventory, Relation, Transaction};
use tl_history::Certificate;
use tl_owner::{Fence, Head, serves_offline};

/// Certificates to look at for one decision. More of them keep the data.
const CERTIFICATES: usize = 1 << 16;

/// The rules and the catalog snapshot that one decision is made under.
#[derive(Clone, Copy)]
pub(crate) struct Rules<'a> {
    pub tx: &'a dyn Transaction,
    pub fence: &'a Fence,
    /// The branch the withdrawal is for, which does not protect its own.
    pub head: Option<&'a Head>,
    /// A proposed policy (JSON) in place of the stored one.
    pub policy: Option<&'a str>,
    /// What every certificate of this revision names, when already read.
    pub named: Option<&'a Inventory>,
}

/// By table, the executions whose certificates name it.
type Holders<'a> = Map<&'a str, Set<String>>;

impl Rules<'_> {
    fn certificates(&self, names: &[&str]) -> Result<Option<Vec<(String, String)>>> {
        let found = match self.named {
            Some(named) => named.certificates(names, CERTIFICATES)?,
            None => self.tx.certificates(names, CERTIFICATES)?,
        };
        Ok((found.len() < CERTIFICATES).then_some(found))
    }

    /// Who names each of `tables`, without the tables that the base of an
    /// undo needs. Without a prepared inventory each call reads every
    /// certificate, so many tables are looked up together.
    fn holders<'a>(&self, tables: &[&'a str]) -> Result<Holders<'a>> {
        let mut holders = Holders::new();
        let Some(found) = self.certificates(tables)? else { return Ok(holders) };
        let executions = found.iter().map(|(_, id)| id.as_str()).collect::<Set<_>>();
        let executions = executions.into_iter().collect::<Vec<_>>();
        let Some(bases) = self.certificates(&executions)? else { return Ok(holders) };
        let bases = bases.iter().filter(|(name, id)| name != id).map(|(name, _)| name).collect::<Set<_>>();
        for table in tables {
            let own = found.iter().filter(|(name, _)| name == table).map(|(_, id)| id);
            holders.insert(*table, own.cloned().collect());
        }
        holders.retain(|_, ids| !ids.iter().any(|id| bases.contains(id)));
        Ok(holders)
    }

    /// How many outputs use `table` without being withdrawn. `None` if
    /// anything else needs it: an undo, a projection, an actor, a failed run,
    /// or what protects one of the outputs that had it. `except` is not
    /// counted, and with `last` the first user found ends the search.
    fn live(
        &self,
        table: &str,
        holders: &Set<String>,
        except: Option<(&str, &str)>,
        last: bool,
    ) -> Result<Option<u64>> {
        let mut live = 0;
        for execution in holders {
            let certificate: Certificate =
                self.tx.get(Relation::Proof, execution)?.ok_or(Error::PlanStale)?;
            let ports = certificate.proof.ports.iter().filter(|(_, root)| root.content == table);
            let ports = ports.map(|(port, _)| port.as_str()).collect::<Vec<_>>();
            // Named only as the base of an undo.
            if ports.is_empty() {
                return Ok(None);
            }
            for port in ports.into_iter().filter(|port| Some((execution.as_str(), *port)) != except) {
                if self.tx.lookup(Relation::Evicted, &tl_owner::port_id(execution, port))?.is_none() {
                    live += 1;
                    if last {
                        return Ok(Some(live));
                    }
                }
                let Some(cached) = tl_history::cached_root(self.tx, execution, port)? else {
                    return Ok(None);
                };
                if cached.recovery
                    || cached.table.as_deref() != Some(table)
                    || protected(self.tx, self.fence, &cached.root, Some(table), self.head, self.policy)?
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(live))
    }

    /// How many outputs still use `table`, the table of the output being
    /// withdrawn, besides that output. `None` if it has to stay regardless.
    pub fn sharing(&self, table: &str, execution: &str, port: &str) -> Result<Option<u64>> {
        let holders = self.holders(&[table])?;
        let Some(holders) = holders.get(table) else { return Ok(None) };
        self.live(table, holders, Some((execution, port)), false)
    }

    /// Those of `tables` whose every output is withdrawn and that nothing
    /// else needs. Their blocks can go once no other table has them.
    pub fn unused<'a>(&self, tables: &'a [String]) -> Result<Vec<&'a str>> {
        let mut unused = Vec::new();
        let mut open = Vec::new();
        for table in tables {
            match self.named.map(|named| named.unused(table)).transpose()?.flatten() {
                Some(true) => unused.push(table.as_str()),
                Some(false) => {}
                None => open.push(table.as_str()),
            }
        }
        if open.is_empty() {
            return Ok(unused);
        }
        let holders = self.holders(&open)?;
        for table in open {
            let free = match holders.get(table) {
                Some(holders) if !holders.is_empty() => {
                    self.live(table, holders, None, true)? == Some(0)
                        && !serves_offline(self.tx, Some(table))?
                        && !self.tx.protected(table, None)?
                }
                _ => false,
            };
            if let Some(named) = self.named {
                named.decide(table, free)?;
            }
            if free {
                unused.push(table);
            }
        }
        Ok(unused)
    }
}
