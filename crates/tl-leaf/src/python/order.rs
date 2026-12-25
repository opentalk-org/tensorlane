//! The hash of the reached statements, with the order of those it matters for.
use super::super::{Hash, Map, Set, digest};
use super::reach::Reach;
use super::scan::Part;
use super::{Links, Module};

impl Module {
    /// `effects` names the imports that run a module with effects.
    pub(super) fn fingerprint(&self, reach: &Reach<'_>, effects: &Set<usize>, links: &Links<'_>) -> Hash {
        let metadata = self.metadata.as_ref().map(ToString::to_string).unwrap_or_default();
        let mut code = vec![metadata.as_str()];
        code.extend(reach.parts.iter().map(|part| part.hash.as_str()));
        let order = self.import_order(reach, effects, links);
        if let Some(order) = &order {
            code.push(order);
        }
        digest("python-module", code)
    }

    /// The docstrings of the reached code, which `fingerprint` leaves out.
    pub(super) fn docstrings(&self, reach: &Reach<'_>) -> Hash {
        let docs = reach.parts.iter().flat_map(|part| part.docs.iter());
        digest("python-docs", self.doc.iter().chain(docs))
    }

    /// The order of the statements whose effect depends on it. Reached
    /// definitions are hashed by name, so moving a function or a constant
    /// changes nothing, but a statement that reads or rebinds a name of this
    /// module while it is imported must stay before or after its peers.
    fn import_order(&self, reach: &Reach<'_>, effects: &Set<usize>, links: &Links<'_>) -> Option<Hash> {
        let mut bindings = Map::<&str, Vec<&Part>>::new();
        for part in &self.parts {
            let others =
                part.binds.iter().chain(&part.sets).filter(|name| part.label.as_ref() != Some(*name));
            for name in part.label.iter().chain(others) {
                bindings.entry(name.as_str()).or_default().push(part);
            }
        }
        // Decorating with an imported name leaves the order of classes free.
        let depends = |part: &Part, name: &str| {
            bindings.get(name).is_some_and(|b| !part.decl || b.iter().any(|p| !p.top_level_import))
        };
        let runs = |part: &Part| {
            part.top_level_import && part.import_indices.iter().any(|index| effects.contains(index))
        };
        // `cfg.RATE = 5` changes what a later default argument reads there.
        let patched = reach.parts.iter().flat_map(|part| &part.patches).collect::<Set<_>>();
        let sensitive = |part: &Part, name: &String| {
            let imported = |b: &&Part| {
                b.top_level_import && b.import_indices.iter().any(|&index| links.local(&self.imports[index]))
            };
            let changed = patched.contains(name) || !effects.is_empty();
            part.decl && changed && bindings.get(name.as_str()).is_some_and(|b| b.iter().any(imported))
        };
        let ordered = |part: &Part| {
            part.label.is_none()
                || part.label.iter().chain(&part.binds).any(|name| bindings[name.as_str()].len() > 1)
                || !part.top_level_import
                    && part.immediate().any(|name| depends(part, name) || sensitive(part, name))
                || part.decl && part.runs() && self.touched(part, links).elsewhere
                || runs(part)
        };
        let mut used = reach.parts.clone();
        used.extend(self.parts.iter().filter(|part| {
            runs(part) && !part.import_indices.iter().any(|index| reach.imports.contains(index))
        }));
        // A star import may rebind any name, so each other statement counts as
        // before or after it.
        let stars = used
            .iter()
            .filter(|part| part.top_level_import && part.label.is_none())
            .map(|part| part.stmt_idx)
            .collect::<Vec<_>>();
        if stars.is_empty() {
            used.retain(|part| ordered(part));
        }
        if used.len() < 2 {
            return None;
        }
        used.sort_by_key(|part| {
            let after = stars.partition_point(|&star| star < part.stmt_idx);
            (after, if ordered(part) { part.position + 1 } else { 0 }, &part.hash)
        });
        Some(digest("python-order", used.into_iter().map(|part| &part.hash)))
    }
}
