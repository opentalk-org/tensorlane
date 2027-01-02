//! Copy the rows that a query selects.
use futures_util::TryStreamExt;
use tl_api::Query;
use tl_core::{Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::CommitId;
use tl_sql::PreparedQuery;
use tl_tables::BlobRefs;
use tl_types::{Commit, TableRoot, TargetKey};

use super::place::{Destination, Selection};
use crate::engine::LocalEngine;
use crate::plan::SCOPE;
use crate::refs::Side;
use crate::rows::TableWriter;
use crate::sql::View;

impl LocalEngine {
    /// Store the result of a query over `source` in `sink`.
    pub(super) async fn slice(
        &self,
        sql: &str,
        (id, source): (&CommitId, &Commit),
        (sink, to): (&Side<'_>, &Destination),
    ) -> Result<Selection> {
        let query = Query { statement: sql.to_owned(), parameters: Default::default() };
        let query = PreparedQuery::parse(&query)?;
        let mut inputs = query.tables();
        let name = match (inputs.next(), inputs.next()) {
            (Some((None, name)), None) if source.names.contains_key(name) => name.to_owned(),
            _ => {
                return Err(invalid(
                    "a slice has to read a table of the branch, without a qualifier, and nothing else",
                ));
            }
        };
        drop(inputs);
        let known = source.names[&name].clone();
        let places = self.blob_columns(&query, source).await?;
        let (fields, mut rows) = self.rows_of(query, (id.clone(), source.clone())).await?;
        // The slice of a source stays a source. Anything else is a table that no operation computes.
        let same = |schema: &Schema| schema == &fields;
        let target = match source.schemas.get(&known).filter(|schema| same(schema)) {
            Some(_) => known,
            None => TargetKey { node: LineageId(digest("slice-v1", [sql, id])), port: None },
        };
        let names = [(name, View::plain(&target, &fields))].into();
        to.check(&names, &[(target.clone(), &fields)].into())?;
        let computed = self.meta(source).await?.computed.contains(&target.node);
        let mut writer = TableWriter::new(&sink.tables, SCOPE, &fields, &target.node.0);
        let blobs: Vec<_> = (0..fields.len()).filter(|&i| fields[i].ty.contains_blob()).collect();
        let (tables, mut copied) = (self.tables_of(source), BlobRefs::new());
        while let Some(page) = rows.try_next().await? {
            for column in blobs.iter().map(|&i| page.column(i)) {
                let mut found = BlobRefs::new();
                for (table, place) in &places {
                    found.extend(tables.find_blobs(table, *place, column).await?);
                }
                found.retain(|key, _| !copied.contains_key(key));
                let new = tables.copy_blobs(&sink.tables, SCOPE, found).await?;
                writer.locate(&new);
                copied.extend(new);
            }
            writer.push(page).await?;
        }
        let root = writer.finish().await?.root;
        Ok(Selection {
            names,
            computed: computed.then(|| target.node.clone()).into_iter().collect(),
            tables: [(target, (fields, root))].into(),
        })
    }

    /// Every stored column with blobs that a query can take them from.
    async fn blob_columns(&self, query: &PreparedQuery, source: &Commit) -> Result<Vec<(TableRoot, usize)>> {
        let views = self.views(source).await?;
        let columns = query.tables().filter_map(|(_, name)| views.get(name)).flat_map(|view| &view.columns);
        let blobs = columns.filter(|(field, ..)| field.ty.contains_blob());
        Ok(blobs.filter_map(|(_, target, i)| Some((source.tables.get(target)?.clone(), *i))).collect())
    }
}
