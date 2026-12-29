//! Corrections and additions to DataFusion 55: plan rewrites, optimizer rules
//! and functions whose standard form is missing or returns wrong rows.
mod columnless;
mod correlated;
mod extremes;
mod map_concat;
mod padded;
mod predicate;
mod pushdown;

pub(crate) use correlated::named;
pub(crate) use extremes::functions as extremes;
pub(crate) use map_concat::function as map_concat;
pub(crate) use padded::rules as physical_rules;
pub(crate) use predicate::{decisions, marked};
pub(crate) use pushdown::rules as logical_rules;
