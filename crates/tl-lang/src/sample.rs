use tl_core::{Result, invalid};
use tl_graph::{Compilation, InputSpec, OpKind};
use tl_syntax::PREVIEW_ROWS;

/// Never turn existing data into an empty table or silently read an entire
/// external dataset when a caller asked to run on a small sample.
pub fn check_sample(compilation: &Compilation, target: &str) -> Result<tl_core::Map<String, String>> {
    let table = compilation.names.tables.get(target).ok_or_else(|| invalid("choose a named table"))?;
    if table.ephemeral {
        return Err(invalid("preview requires a stored output"));
    }
    let mut seen = tl_core::Set::new();
    let mut editable = tl_core::Map::new();
    let mut pending = vec![&table.row.node];
    pending.extend(table.columns.values().map(|r| &r.node));
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let op = compilation.graph.nodes.get(id).ok_or_else(|| invalid("missing preview dependency"))?;
        match &op.kind {
            OpKind::Input(InputSpec::Inline(rows)) if rows.len() <= PREVIEW_ROWS => {}
            OpKind::Input(InputSpec::Editable) => {
                let names = &compilation.names;
                let name = names
                    .editable
                    .iter()
                    .find(|k| names.tables.get(*k).is_some_and(|t| t.row.node == *id))
                    .ok_or_else(|| invalid("missing editable input declaration"))?;
                editable.insert(name.clone(), id.0.clone());
                if editable.len() > 8 {
                    return Err(invalid("preview supports up to eight editable inputs"));
                }
            }
            OpKind::Input(_) => {
                return Err(invalid(
                    "preview needs bounded inputs. Use a branch run for external files and historical data",
                ));
            }
            OpKind::Loop { max_iters: None, .. } => return Err(invalid("cannot preview an unbounded loop")),
            _ => {}
        }
        pending.extend(op.inputs.values().map(|r| &r.node));
    }
    Ok(editable)
}
