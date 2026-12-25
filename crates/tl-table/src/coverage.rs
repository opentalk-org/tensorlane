//! Pure coverage digests of sealed ports.
use tl_catalog::TableRoot;
use tl_core::{Hash, Map, Result, digest};
use tl_db::encode;
use tl_graph::PortId;
use tl_work::Coverage;

// The canonical page hash identifies the value independently of physical
// paging. Dense coverage is inline in the certificate, including empty ports.
pub fn table_coverage(scopes: u64, ports: &Map<PortId, TableRoot>) -> Result<Coverage> {
    Ok(Coverage {
        root: digest("catalog-page-v1", [encode(&(scopes, ports))?]),
        order: digest("output-order", ports.values().map(|p| &p.domain)),
        scopes,
        completed: scopes,
        ready: None,
        routes: None,
    })
}

pub fn delivered_coverage(mut coverage: Coverage, ready: Option<Hash>) -> Coverage {
    if let Some(trace) = ready {
        coverage.root = digest("delivery-trace-v1", [&coverage.root, &trace]);
        coverage.ready = Some(trace);
    }
    coverage
}

pub fn bundle_coverage(mut cover: Coverage, order: Hash, routes: Option<Hash>) -> Result<Coverage> {
    cover.root = digest("parent-ranges-v1", [encode(&(&cover.root, &order, &routes))?]);
    cover.order = order;
    cover.routes = routes;
    Ok(cover)
}
