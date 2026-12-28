//! A large SDK attachment is a private spool associated with one typed
//! row. The edit never names a server path or supplies a blob descriptor.
use arrow_array::RecordBatch;
use std::{fs::File, io::Seek};
use tl_columns::StoredFile;
use tl_core::{Hash, Map, Result, invalid, runtime};
use tl_graph::Schema;
use tl_owner::Owner;
use tl_storage::ObjectStore;
use tl_stream::{
    Attachments, apply_attachments, attachment_column, attachment_descriptor, check_attachment_cell,
};

#[derive(Debug)]
pub struct EditBatch {
    pub rows: RecordBatch,
    pub files: Map<String, File>,
    /// Files this store already has.
    pub stored: Vec<StoredFile>,
}

impl From<RecordBatch> for EditBatch {
    fn from(rows: RecordBatch) -> Self {
        Self { rows, files: Map::new(), stored: Vec::new() }
    }
}

impl EditBatch {
    pub(super) async fn stage<S: ObjectStore>(
        self,
        store: &Owner<S>,
        schema: &Schema,
        accept: bool,
    ) -> Result<RecordBatch> {
        let Self { rows, files, stored } = self;
        if files.is_empty() && stored.is_empty() {
            return Ok(rows);
        }
        let bad = || invalid("invalid blob attachment in edit");
        if !accept || !files.is_empty() && rows.num_rows() != 1 || schema.len() != rows.num_columns() {
            return Err(bad());
        }
        store.read(|tx, f| stored.iter().try_for_each(|file| known(tx, f, &file.hash(), file.len())))?;
        let mut values = Attachments::new();
        tl_stream::place_files(&rows, schema, &stored, &mut values)?;
        for (name, mut file) in files {
            let i = attachment_column(schema, &name)?;
            check_attachment_cell(&rows, schema, i, 0)?;
            file.rewind().map_err(runtime)?;
            let len = file.metadata().map_err(runtime)?.len();
            let hash = store.upload_file(file, len, 128 << 20).await?;
            values.entry(i).or_default().insert(0, attachment_descriptor(&hash, len));
        }
        apply_attachments(rows, values, store).await
    }
}

/// Refuse a file that this store does not have in full.
pub(super) fn known(tx: &dyn tl_db::Transaction, f: &tl_owner::Fence, hash: &Hash, len: u64) -> Result<()> {
    let id = tl_run::ArtifactId(hash.clone());
    let missing = |_| tl_core::Error::NotFound("the project has no such file, or it expired".into());
    let location = tl_owner::payload_location(tx, &id).map_err(missing)?;
    tl_owner::check_blob(&location, f.id(), &id, len)
}
