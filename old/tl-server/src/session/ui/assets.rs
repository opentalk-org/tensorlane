//! The Workbench's static files, embedded at build time.

/// The MIME type and bytes of a Workbench file. Include paths stay literal
/// so the source scanner can bind every asset to the repository snapshot
/// before a build. The JavaScript set is the module graph reachable from
/// workbench/index.html (static and dynamic imports, the layout worker and
/// the playback worker).
pub(super) fn asset(path: &str) -> Option<(&'static str, &'static [u8])> {
    let path = if path == "/" { "/index.html" } else { path };
    Some(match path {
        "/index.html" => ("text/html", include_bytes!("../../../../../ui/workbench/index.html")),
        "/actions.js" => ("text/javascript", include_bytes!("../../../../../ui/actions.js")),
        "/assets/elk.js" => ("text/javascript", include_bytes!("../../../../../ui/assets/elk.js")),
        "/assets/preact.js" => ("text/javascript", include_bytes!("../../../../../ui/assets/preact.js")),
        "/assets/tree-sitter.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/assets/tree-sitter.js"))
        }
        "/ide/data.js" => ("text/javascript", include_bytes!("../../../../../ui/ide/data.js")),
        "/ide/lineage.js" => ("text/javascript", include_bytes!("../../../../../ui/ide/lineage.js")),
        "/ide/plan.js" => ("text/javascript", include_bytes!("../../../../../ui/ide/plan.js")),
        "/ide/services.js" => ("text/javascript", include_bytes!("../../../../../ui/ide/services.js")),
        "/playback.js" => ("text/javascript", include_bytes!("../../../../../ui/playback.js")),
        "/presentation.js" => ("text/javascript", include_bytes!("../../../../../ui/presentation.js")),
        "/session.js" => ("text/javascript", include_bytes!("../../../../../ui/session.js")),
        "/syntax.js" => ("text/javascript", include_bytes!("../../../../../ui/syntax.js")),
        "/workbench/begin.js" => ("text/javascript", include_bytes!("../../../../../ui/workbench/begin.js")),
        "/workbench/graph/hover.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/hover.js"))
        }
        "/workbench/graph/layered/build.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/build.js"))
        }
        "/workbench/graph/layered/channels.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/channels.js"))
        }
        "/workbench/graph/layered/coords.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/coords.js"))
        }
        "/workbench/graph/layered/order.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/order.js"))
        }
        "/workbench/graph/layered/place.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/place.js"))
        }
        "/workbench/graph/layered/simplex.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/simplex.js"))
        }
        "/workbench/graph/layered/tracks.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/tracks.js"))
        }
        "/workbench/graph/layered/units.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layered/units.js"))
        }
        "/workbench/graph/layout.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layout.js"))
        }
        "/workbench/graph/layout.worker.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/layout.worker.js"))
        }
        "/workbench/graph/loops.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/loops.js"))
        }
        "/workbench/graph/minimap.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/minimap.js"))
        }
        "/workbench/graph/model.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/model.js"))
        }
        "/workbench/graph/nudge.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/nudge.js"))
        }
        "/workbench/graph/place.worker.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/place.worker.js"))
        }
        "/workbench/graph/render.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/render.js"))
        }
        "/workbench/graph/route.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/route.js"))
        }
        "/workbench/graph/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/graph/view.js"))
        }
        "/workbench/grid/cells.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/grid/cells.js"))
        }
        "/workbench/grid/export.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/grid/export.js"))
        }
        "/workbench/grid/table.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/grid/table.js"))
        }
        "/workbench/grid/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/grid/view.js"))
        }
        "/workbench/host.js" => ("text/javascript", include_bytes!("../../../../../ui/workbench/host.js")),
        "/workbench/lib/fence.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/fence.js"))
        }
        "/workbench/lib/fileicons.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/fileicons.js"))
        }
        "/workbench/lib/format.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/format.js"))
        }
        "/workbench/lib/h.js" => ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/h.js")),
        "/workbench/lib/highlight.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/highlight.js"))
        }
        "/workbench/lib/life.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/life.js"))
        }
        "/workbench/lib/platform.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/platform.js"))
        }
        "/workbench/lib/preact.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/preact.js"))
        }
        "/workbench/lib/store.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/store.js"))
        }
        "/workbench/lib/symbols.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/symbols.js"))
        }
        "/workbench/lib/tokens.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/tokens.js"))
        }
        "/workbench/lib/types.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/types.js"))
        }
        "/workbench/main.js" => ("text/javascript", include_bytes!("../../../../../ui/workbench/main.js")),
        "/workbench/media/audio.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/audio.js"))
        }
        "/workbench/media/binary.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/binary.js"))
        }
        "/workbench/media/image.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/image.js"))
        }
        "/workbench/media/load.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/load.js"))
        }
        "/workbench/media/sound.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/sound.js"))
        }
        "/workbench/media/video.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/video.js"))
        }
        "/workbench/media/wave.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/media/wave.js"))
        }
        "/workbench/modes.js" => ("text/javascript", include_bytes!("../../../../../ui/workbench/modes.js")),
        "/workbench/program.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/program.js"))
        }
        "/workbench/shell/dialog.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/dialog.js"))
        }
        "/workbench/shell/frame.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/frame.js"))
        }
        "/workbench/shell/keys.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/keys.js"))
        }
        "/workbench/shell/menu.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/menu.js"))
        }
        "/workbench/shell/runs.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/runs.js"))
        }
        "/workbench/shell/overview.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/overview.js"))
        }
        "/workbench/shell/palette.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/palette.js"))
        }
        "/workbench/shell/picker.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/picker.js"))
        }
        "/workbench/shell/projects.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/projects.js"))
        }
        "/workbench/shell/remove.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/remove.js"))
        }
        "/workbench/shell/search.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/search.js"))
        }
        "/workbench/shell/stage.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/stage.js"))
        }
        "/workbench/shell/toast.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/toast.js"))
        }
        "/workbench/views/apps/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/apps/page.js"))
        }
        "/workbench/views/changes/data.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/data.js"))
        }
        "/workbench/views/changes/editor.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/editor.js"))
        }
        "/workbench/views/changes/files.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/files.js"))
        }
        "/workbench/views/changes/impact.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/impact.js"))
        }
        "/workbench/views/changes/model.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/model.js"))
        }
        "/workbench/views/changes/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/page.js"))
        }
        "/workbench/views/changes/rows.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/rows.js"))
        }
        "/workbench/views/code/actions.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/actions.js"))
        }
        "/workbench/views/code/card.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/card.js"))
        }
        "/workbench/views/code/expand.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/expand.js"))
        }
        "/workbench/views/code/hover.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/hover.js"))
        }
        "/workbench/views/code/markdown.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/markdown.js"))
        }
        "/workbench/views/code/text.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/text.js"))
        }
        "/workbench/views/code/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/view.js"))
        }
        "/workbench/views/custom/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/view.js"))
        }
        "/workbench/views/data/record.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/data/record.js"))
        }
        "/workbench/views/data/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/data/view.js"))
        }
        "/workbench/views/deps/impact.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/deps/impact.js"))
        }
        "/workbench/views/deps/imports.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/deps/imports.js"))
        }
        "/workbench/views/deps/model.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/deps/model.js"))
        }
        "/workbench/views/deps/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/deps/page.js"))
        }
        "/workbench/views/drawer.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/drawer.js"))
        }
        "/workbench/views/fleet/meter.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/meter.js"))
        }
        "/workbench/views/fleet/nodes.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/nodes.js"))
        }
        "/workbench/views/fleet/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/page.js"))
        }
        "/workbench/views/fleet/services.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/services.js"))
        }
        "/workbench/views/fleet/summary.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/summary.js"))
        }
        "/workbench/views/info.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/info.js"))
        }
        "/workbench/views/outline.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/outline.js"))
        }
        "/workbench/views/pipeline.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/pipeline.js"))
        }
        "/workbench/views/runs/branches.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/branches.js"))
        }
        "/workbench/views/runs/commits.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/commits.js"))
        }
        "/workbench/views/runs/graph.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/graph.js"))
        }
        "/workbench/views/runs/header.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/header.js"))
        }
        "/workbench/views/runs/lanes.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/lanes.js"))
        }
        "/workbench/views/runs/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/page.js"))
        }
        "/workbench/views/runs/switcher.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/runs/switcher.js"))
        }
        "/workbench/views/sql/editor.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/sql/editor.js"))
        }
        "/workbench/views/sql/history.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/sql/history.js"))
        }
        "/workbench/views/sql/results.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/sql/results.js"))
        }
        "/workbench/views/sql/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/sql/view.js"))
        }
        "/workbench/views/storage/evicted.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/storage/evicted.js"))
        }
        "/workbench/views/storage/free.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/storage/free.js"))
        }
        "/workbench/views/storage/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/storage/page.js"))
        }
        "/workbench/views/storage/rule.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/storage/rule.js"))
        }
        "/workbench/views/storage/tables.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/storage/tables.js"))
        }
        "/workbench/theme/base.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/base.css"))
        }
        "/workbench/theme/changes.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/changes.css"))
        }
        "/workbench/theme/deps.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/deps.css"))
        }
        "/workbench/theme/frame.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/frame.css"))
        }
        "/workbench/theme/graph.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/graph.css"))
        }
        "/workbench/theme/grid.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/grid.css"))
        }
        "/workbench/theme/overview.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/overview.css"))
        }
        "/workbench/theme/shell.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/shell.css"))
        }
        "/workbench/theme/storage.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/storage.css"))
        }
        "/workbench/theme/tokens.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/tokens.css"))
        }
        "/workbench/theme/views.css" => {
            ("text/css", include_bytes!("../../../../../ui/workbench/theme/views.css"))
        }
        "/assets/tree-sitter.wasm" => {
            ("application/wasm", include_bytes!("../../../../../ui/assets/tree-sitter.wasm"))
        }
        "/assets/tlane.wasm" => ("application/wasm", include_bytes!("../../../../../ui/assets/tlane.wasm")),
        "/assets/python.wasm" => ("application/wasm", include_bytes!("../../../../../ui/assets/python.wasm")),
        "/assets/rust.wasm" => ("application/wasm", include_bytes!("../../../../../ui/assets/rust.wasm")),
        "/assets/python.scm" => ("text/plain", include_bytes!("../../../../../ui/assets/python.scm")),
        "/assets/rust.scm" => ("text/plain", include_bytes!("../../../../../ui/assets/rust.scm")),
        "/highlights.scm" => {
            ("text/plain", include_bytes!("../../../../../editors/tree-sitter-tlane/queries/highlights.scm"))
        }
        _ => return super::assets_ext::asset(path),
    })
}

#[cfg(test)]
mod tests {
    /// A Workbench file that is not embedded would 404 only in a release build.
    #[test]
    fn every_workbench_file_is_served_as_built() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../ui");
        // ui/assets holds the vendored runtimes and Tree-sitter grammars; their
        // licenses ship in the repository, not over HTTP.
        let mut pending = vec![root.join("workbench"), root.join("assets")];
        let mut served = 0;
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                    continue;
                }
                if path.extension().is_some_and(|extension| extension == "LICENSE")
                    || path.to_str().is_some_and(|p| p.ends_with(".d.ts"))
                {
                    continue;
                }
                let name = format!("/{}", path.strip_prefix(&root).unwrap().to_str().unwrap());
                // The entry page is served at the root.
                let name = if name == "/workbench/index.html" { "/index.html".into() } else { name };
                let (_, bytes) = super::asset(&name).unwrap_or_else(|| panic!("{name} is not embedded"));
                assert_eq!(bytes, std::fs::read(&path).unwrap(), "{name} is stale");
                served += 1;
            }
        }
        assert!(served > 50, "found only {served} Workbench files");
        assert!(super::asset("/").is_some_and(|(mime, _)| mime == "text/html"));
    }
}
