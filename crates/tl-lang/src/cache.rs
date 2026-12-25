//! One listing and one set of source bytes for all parsers in a compilation.
use crate::index::Module;
use tl_core::{Map, Result};
use tl_leaf::Sources;
use tl_source::Vfs;

#[derive(Default)]
pub struct SourceCache {
    pub leaves: tl_leaf::SourceCache,
    pipelines: Map<String, Module>,
    #[cfg(test)]
    pub parses: Map<String, usize>,
}

impl SourceCache {
    pub fn with_sources<T>(
        &mut self,
        vfs: &dyn Vfs,
        build: impl FnOnce(&Sources<'_>, &mut Map<String, Module>) -> Result<T>,
    ) -> Result<T> {
        let sources = self.leaves.open(vfs)?;
        // Drop the old buffer as soon as the current snapshot has proved equality.
        self.pipelines.retain(|path, module| {
            let previous = std::mem::take(&mut module.bytes);
            sources.bytes(path).is_ok_and(|bytes| bytes == previous)
        });
        let result = build(&sources, &mut self.pipelines);
        // Keep a bounded set of successful parses. Even empty files cost space.
        let mut budget = 1 << 20;
        self.leaves.retain(sources, |path, bytes| {
            if !path.ends_with(".tlane") {
                return;
            }
            let Some(module) = self.pipelines.get_mut(path) else { return };
            let cost = path.len() + bytes.len() + size_of::<Module>();
            if cost <= budget {
                budget -= cost;
                module.bytes = bytes;
            } else {
                self.pipelines.remove(path);
            }
        });
        #[cfg(test)]
        {
            self.parses = std::mem::take(&mut self.leaves.parses);
        }
        vfs.ensure_current()?;
        result
    }
}
