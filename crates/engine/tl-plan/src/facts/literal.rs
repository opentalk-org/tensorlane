//! The table version of a literal, which its rows in the graph already determine.
use tl_core::{Result, digest, invalid};
use tl_graph::{InputSpec, OpKind, OpNode};
use tl_types::TableHandle;

/// Logical block limit of an inline literal.
const LITERAL_BLOCK_ROWS: u64 = 2048;

/// The version of an inline literal node, with one value digest per column.
/// `domain` and `content` follow the node, so row identities change whenever
/// the literal changes, while `columns` depend only on each column's type and
/// cells. A consumer's value key then ignores edits to columns it does not read.
pub(crate) fn literal(node: &OpNode) -> Result<TableHandle> {
    let OpKind::Input(InputSpec::Inline(rows)) = &node.kind else {
        return Err(invalid("expected an inline literal"));
    };
    let schema = node.outputs.get("").ok_or_else(|| invalid("literal without a table port"))?;
    if rows.iter().any(|row| row.len() != schema.len()) {
        return Err(invalid("inline row width does not match schema"));
    }
    let count = rows.len().to_string();
    let content = digest("literal-v1", [node.id.0.as_str(), count.as_str()]);
    let columns = schema
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let head = [tl_graph::schema_hash(std::slice::from_ref(field)), count.clone()];
            digest("literal-column-v1", head.into_iter().chain(rows.iter().map(|row| row[i].clone())))
        })
        .collect();
    Ok(TableHandle {
        domain: content.clone(),
        content,
        row_ids: None,
        columns,
        rows: rows.len() as u64,
        blocks: (rows.len() as u64).div_ceil(LITERAL_BLOCK_ROWS),
        shape: digest("literal-shape-v1", [count]),
    })
}
