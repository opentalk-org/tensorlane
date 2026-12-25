//! Embedded Workbench assets for outer-boundary and secondary views (the SDK,
//! custom views, apps view, changes/code views, and fleet services panel).

pub(super) const VIEW_FRAME: &str = "/workbench/views/custom/frame.html";
// srcdoc inherits the Workbench's script restrictions. Give only the opaque
// view frame its own policy for self-contained HTML dashboards.
pub(super) const VIEW_POLICY: hyper::header::HeaderValue = hyper::header::HeaderValue::from_static(
    "sandbox allow-scripts; frame-ancestors 'self'; base-uri 'none'; default-src 'none'; \
     script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; media-src blob:",
);

pub(super) fn asset(path: &str) -> Option<(&'static str, &'static [u8])> {
    Some(match path {
        VIEW_FRAME => ("text/html", include_bytes!("../../../../../ui/workbench/views/custom/frame.html")),
        "/workbench/views/custom/bridge.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/bridge.js"))
        }
        "/workbench/views/custom/bundle.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/bundle.js"))
        }
        "/workbench/views/custom/client.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/client.js"))
        }
        "/workbench/shell/site.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/shell/site.js"))
        }
        "/workbench/views/apps/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/apps/page.js"))
        }
        "/workbench/views/changes/data.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/data.js"))
        }
        "/workbench/inspect.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/inspect.js"))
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
        "/workbench/views/changes/map.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/map.js"))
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
        "/workbench/views/custom/page.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/page.js"))
        }
        "/workbench/views/custom/tab.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/tab.js"))
        }
        "/workbench/views/apps/run.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/apps/run.js"))
        }
        "/workbench/views/apps/tab.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/apps/tab.js"))
        }
        "/workbench/views/custom/view.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/custom/view.js"))
        }
        "/workbench/views/fleet/services.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/fleet/services.js"))
        }
        "/workbench/views/sql/tabs.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/sql/tabs.js"))
        }
        "/workbench/grid/screen.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/grid/screen.js"))
        }
        "/workbench/lib/screen.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/lib/screen.js"))
        }
        "/workbench/screen/client.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/client.js"))
        }
        "/workbench/screen/connect.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/connect.js"))
        }
        "/workbench/screen/hub.worker.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/hub.worker.js"))
        }
        "/workbench/screen/id.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/id.js"))
        }
        "/workbench/screen/person.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/person.js"))
        }
        "/workbench/screen/port.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/port.js"))
        }
        "/workbench/screen/show.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/show.js"))
        }
        "/workbench/screen/state.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/state.js"))
        }
        "/workbench/screen/target.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/screen/target.js"))
        }
        "/workbench/views/changes/screen.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/changes/screen.js"))
        }
        "/workbench/views/code/screen.js" => {
            ("text/javascript", include_bytes!("../../../../../ui/workbench/views/code/screen.js"))
        }
        _ => return sdk(path),
    })
}

/// The modules of the JavaScript SDK, for pages that open a project themselves.
fn sdk(path: &str) -> Option<(&'static str, &'static [u8])> {
    let module: &[u8] = match path.strip_prefix("/workbench/sdk/")? {
        "actor.js" => include_bytes!("../../../../../js/actor.js"),
        "data.js" => include_bytes!("../../../../../js/data.js"),
        "errors.js" => include_bytes!("../../../../../js/errors.js"),
        "index.js" => include_bytes!("../../../../../js/index.js"),
        "runs.js" => include_bytes!("../../../../../js/runs.js"),
        "server.js" => include_bytes!("../../../../../js/server.js"),
        "values.js" => include_bytes!("../../../../../js/values.js"),
        "watch.js" => include_bytes!("../../../../../js/watch.js"),
        "wire.js" => include_bytes!("../../../../../js/wire.js"),
        _ => return None,
    };
    Some(("text/javascript", module))
}
