//! Byte values above the inline limit are stored by reference. A read returns
//! their addresses, beside the small values of others.
use super::{
    fixture::{Fixture, at},
    *,
};
use arrow_array::{BinaryArray, Int64Array, RecordBatch};
use tl_api::{EditAction, EditRequest};
use tl_repo::Repository;

const LARGE: usize = 70_000;

/// Append rows `ids` whose value is `size` bytes of their number.
async fn append(project: &Fixture, ids: std::ops::Range<i64>, size: usize) -> Result<()> {
    let request = EditRequest {
        source: project.plan(&[])?.source,
        path: "flow.tlane".into(),
        name: "clips".into(),
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
        action: EditAction::Append,
        data_only: false,
        coalesce_ms: None,
    };
    let rows = move |schema: arrow_schema::SchemaRef| {
        let data = BinaryArray::from_iter_values(ids.clone().map(|id| vec![id as u8; size]));
        // Columns that are empty beside a block of large values.
        let large = |ids: std::ops::Range<i64>, block: i64| {
            let value = vec![7; LARGE];
            let filled = (ids.start / 2048 == block).then_some(ids.start);
            BinaryArray::from_iter(ids.map(|id| (Some(id) == filled).then(|| value.clone())))
        };
        let (early, late) = (large(ids.clone(), 0), large(ids.clone(), 1));
        let ids = Int64Array::from_iter_values(ids);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(ids), Arc::new(data), Arc::new(early), Arc::new(late)],
        );
        futures::stream::iter([batch.map_err(runtime)])
    };
    project.owner.edit(&project.caller, request, rows).await.map(|_| ())
}

/// A column with both kinds of values holds each in its own field.
fn small(value: &Value) -> &str {
    value.get("inline").unwrap_or(value).as_str().unwrap()
}

fn address(value: &Value) -> Vec<u8> {
    let text = value.get("descriptor").unwrap_or(value).as_str().unwrap().as_bytes();
    text.chunks(2).map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()).collect()
}

#[test]
fn large_byte_values_open_beside_small_ones() -> Result<()> {
    on_worker_stack(async {
        let project =
            Fixture::new("external clips: { key id: int, data: bytes, early: bytes?, late: bytes? }\n")?;
        let files = tl_repo::GitRepository::open(&project.repo)?.working_tree(&Default::default())?;
        let roots = tl_lang::allocate_roots(&files, &Default::default(), &mut |_| "a".repeat(64))?;
        let root = &roots["flow.tlane:clips"];
        let lock =
            format!("[roots.\"flow.tlane:clips\"]\nid = \"{}\"\nschema = \"{}\"\n", root.id, root.schema);
        std::fs::write(project.repo.join("tl.lock"), lock).unwrap();
        // Whole blocks of small values, then one of large values.
        let block = 2048;
        append(&project, 0..block, 3).await?;
        append(&project, block..block + 2, LARGE).await?;
        let commit = project.owner.log(&project.caller, "main".into(), None, 1)?.page()?[0].commit.clone();
        let read = async |filter: &str, block: Option<u64>| {
            let statement = format!("SELECT id, data FROM \"flow.tlane:clips\" WHERE {filter} ORDER BY _pos");
            project.read(statement, Some(at(&commit, block))).await
        };
        // The data of rows 2046 to 2049. A stored one opens by its address.
        for (block, sizes) in
            [(Some(0), vec![3, 3]), (Some(1), vec![LARGE; 2]), (None, vec![3, 3, LARGE, LARGE])]
        {
            let answer = read("id >= 2046", block).await?;
            let rows = answer["rows"].as_array().unwrap();
            assert_eq!(rows.len(), sizes.len(), "{answer}");
            for (row, size) in rows.iter().zip(sizes) {
                let value = vec![row["id"].as_i64().unwrap() as u8; size];
                if size < LARGE {
                    assert_eq!(small(&row["data"]), hex(&value));
                    continue;
                }
                let (length, reader) =
                    project.owner.sign_blob_descriptor(&project.caller, &address(&row["data"]))?;
                assert_eq!(length, size as u64);
                let tl_store::MediaReader::Local(read) = reader else { panic!("a local file") };
                assert_eq!(read(0..100).await?, value[..100]);
            }
        }
        // Blocks without a value show as empty, in either order.
        let holes = async |block| -> Result<Vec<[bool; 2]>> {
            let statement =
                "SELECT early, late FROM \"flow.tlane:clips\" WHERE id IN (0, 1, 2048, 2049) ORDER BY _pos";
            let answer = project.read(statement, Some(at(&commit, block))).await?;
            let filled = |value: &Value| {
                let address = value.get("descriptor").unwrap_or(value);
                assert!(value.get("inline").is_none_or(Value::is_null), "{value}");
                !address.is_null()
            };
            Ok(answer["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| [filled(&r["early"]), filled(&r["late"])])
                .collect())
        };
        let (first, second, empty) = ([true, false], [false, true], [false, false]);
        assert_eq!(holes(Some(0)).await?, [first, empty]);
        assert_eq!(holes(Some(1)).await?, [second, empty]);
        assert_eq!(holes(None).await?, [first, empty, second, empty]);
        // A page of small values filters by content. Content that is stored by
        // reference is refused, never compared as its reference.
        let found = read("data = X'010101'", Some(0)).await?;
        assert_eq!(found["rows"].as_array().unwrap().len(), 8);
        assert!(read("data = X'010101'", Some(1)).await.is_err());
        Ok(())
    })
}
