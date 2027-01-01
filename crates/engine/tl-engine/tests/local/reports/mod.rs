//! What runs, plans and versions tell about themselves.
mod costs;
mod files;
mod offline;
mod progress;
mod storage;
mod unused;
mod versions;

use tl_graph::Compilation;

use crate::rig::{Rig, compile, target};

const SOURCE: &str = "external numbers: { x: int }
store let a = double(numbers.x)
store let b = slow(a.value)
";

/// `SOURCE` over an empty table that got these rows since.
async fn filled(rig: &Rig, values: impl IntoIterator<Item = i64>) -> Compilation {
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), values).await;
    source
}
