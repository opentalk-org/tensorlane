//! Typed catalog relations and the table that stores each of them.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Relation {
    Revision,
    Lease,
    Evicted,
    Retired,
    Pack,
    Lost,
    Link,
    Pin,
    Run,
    Group,
    Proof,
    Commit,
    Table,
    Upload,
    Location,
    Page,
    Authority,
    Branch,
    /// Disposable: value-keyed scopes for early cutoff (`history::value`).
    ValueScope,
    /// Disposable: value-index segment manifests (`values`).
    ValueSegment,
}

pub(crate) const TABLES: &[(Relation, &str)] = &[
    (Relation::Revision, "revisions"),
    (Relation::Lease, "leases"),
    (Relation::Evicted, "evicted"),
    (Relation::Retired, "retired"),
    (Relation::Pack, "packs"),
    (Relation::Lost, "unavailable"),
    (Relation::Link, "links"),
    (Relation::Pin, "pins"),
    (Relation::Run, "runs"),
    (Relation::Group, "groupings"),
    (Relation::Proof, "completions"),
    (Relation::Commit, "commits"),
    (Relation::Table, "tables"),
    (Relation::Upload, "uploads"),
    (Relation::Location, "locations"),
    (Relation::Page, "pages"),
    (Relation::Authority, "authority"),
    (Relation::Branch, "branches"),
    (Relation::ValueScope, "value_scopes"),
    (Relation::ValueSegment, "value_segments"),
];

pub(crate) fn table(r: Relation) -> &'static str {
    let (relation, name) = TABLES[r as usize];
    assert!(r == relation);
    name
}

impl Relation {
    /// Every relation, in table order.
    pub fn all() -> impl Iterator<Item = Relation> {
        TABLES.iter().map(|&(relation, _)| relation)
    }
}
