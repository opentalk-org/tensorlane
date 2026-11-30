//! View classification: row-local, set-based or refused. Owner: S-cat.

use fg_model::Result;
use lance::deps::datafusion::logical_expr::LogicalPlan;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::BTreeSet;

pub enum ViewClass {
    RowLocal { driving: String },
    SetBased { groups: Vec<String> },
    Refused(String),
}

pub fn classify(_plan: &LogicalPlan) -> ViewClass {
    todo!("S-cat")
}

/// The tables a view's SQL reads.
pub fn view_reads(_sql: &str, _ctx: &SessionContext) -> Result<BTreeSet<String>> {
    todo!("S-cat")
}
