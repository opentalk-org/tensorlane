//! Close complete windows as their last row arrives. A short tail becomes
//! a window only on verified EOF. No invocation crosses a logical boundary.
use super::{Output, Projection, Streams, Task, WorkerCall, groups::Pending, invocation::Binding};
use tl_core::{Result, invalid};
use tl_graph::SlotKey;

pub(super) async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    domain: &SlotKey,
    width: u32,
) -> Result<u64> {
    let names = task.operation.inputs.keys().filter(|s| *s != domain).cloned().collect::<Vec<_>>();
    let unit = task.units.first().ok_or_else(|| invalid("missing window assignment"))?;
    let mut projection = Projection::open(task, inputs, unit, &names).await?;
    let binding = Binding::new(task.operation)?;
    let mut scope = 0u64;
    let mut pending = Pending::default();
    let width = width as usize;
    if width == 0 {
        return Err(invalid("invalid window size"));
    }
    while let Some(pages) = projection.next().await? {
        let rows = pages[0].num_rows();
        let mut start = 0;
        while start < rows {
            let available = rows - start;
            let full = (pending.rows + available) / width * width;
            let take = if full == 0 { available } else { full - pending.rows };
            pending.append(&names, &pages, start, take)?;
            start += take;
            if full > 0 {
                let call = binding.projected(pending.finish(domain)?);
                scope += call.invoke_at(worker, output, scope).await?;
            }
        }
    }
    if pending.rows != 0 {
        let call = binding.projected(pending.finish(domain)?);
        scope += call.invoke_at(worker, output, scope).await?;
    }
    Ok(scope)
}
