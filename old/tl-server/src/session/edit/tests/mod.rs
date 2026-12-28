use super::*;
use arrow_array::{
    Array, BinaryArray, Float64Array, Int64Array, ListArray, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType as D, Field, Schema, TimeUnit};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_net::Credit;

fn everyone() -> tl_run::Caller {
    tl_run::Caller::unlimited("test", tl_run::StoreId("s".into()))
}

fn unmetered() -> Keys {
    Keys::local(std::path::Path::new("unused"))
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("x", D::Int64, false)]))
}

#[test]
fn rejects_shape_type_range_and_duplicate_fields_without_echoing_input() {
    for line in [
        r#"{"x":true}"#,
        r#"{"x":null}"#,
        r#"{"x":"secret"}"#,
        r#"{"x":1e0}"#,
        r#"{"x":9223372036854775808}"#,
        r#"{"x":-9223372036854775809}"#,
        r#"{"x":1,"\u0078":2}"#,
        r#"{"x":1,"secret":0}"#,
        r#"{"x":1} {"x":2}"#,
        "{}",
        "[0]",
        "",
        "{\"x\":1}\n\n",
    ] {
        let error = tl_columns::decode_json_batch(schema(), line.as_bytes()).unwrap_err();
        assert!(error.to_string().contains("malformed edit row"));
        assert!(!error.to_string().contains("secret"));
    }
    let legal = b"{\"x\":-9223372036854775808}\n{\"x\":9223372036854775807}";
    let (batch, _) = tl_columns::decode_json_batch(schema(), legal).unwrap();
    let ints = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ints.values(), &[i64::MIN, i64::MAX]);
}

#[test]
fn typed_lists_timestamps_inline_blobs_signed_zero_and_nullable_float() {
    let schema = tl_columns::inline_schema(Arc::new(Schema::new(vec![
        Field::new("list", D::List(Arc::new(Field::new("item", D::Utf8, true))), true),
        Field::new("time", D::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("blob", D::FixedSizeBinary(52), true),
        Field::new("f", D::Float64, true),
    ])));
    let input = br#"{"time":"1970-01-01T00:00:00.001001","list":["x", null],"blob":"AQI=","f":-0.0}
{"list":[],"blob":"","f":0.0,"time":"1970-01-01T01:00:00+01:00"}
{"list":null,"blob":null,"f":null,"time":null}
{"list":null,"blob":null,"f":11,"time":null}"#;
    let (batch, _) = tl_columns::decode_json_batch(schema, input).unwrap();
    let list = batch.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    let text = list.value(0);
    let text = text.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(text.value(0), "x");
    assert!(text.is_null(1));
    assert_eq!(list.value_length(1), 0);
    assert!(list.is_null(2));
    let times = batch.column(1).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    assert_eq!((times.value(0), times.value(1)), (1001, 0));
    let bytes = batch.column(2).as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(bytes.value(0), &[1, 2]);
    assert!(bytes.value(1).is_empty());
    assert!(bytes.is_null(2));
    let floats = batch.column(3).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(floats.value(0).to_bits(), (-0.0f64).to_bits());
    assert_eq!(floats.value(1).to_bits(), 0);
    assert!(floats.is_null(2));
    assert_eq!(floats.value(3), 11.);
}

fn fragment(bytes: &[u8]) -> Vec<u8> {
    [&[EDIT_FRAGMENT], bytes].concat()
}

fn end(total: usize) -> Vec<u8> {
    [&[EDIT_END][..], &(total as u64).to_le_bytes()].concat()
}

#[test]
fn frame_lengths_tags_and_explicit_complete_byte_count() {
    let mut body = Body::default();
    for invalid in
        [vec![], vec![0], vec![EDIT_FRAGMENT], vec![EDIT_END], end(1), fragment(&vec![0; FRAME_BYTES])]
    {
        assert!(body.push(&invalid).is_err());
    }
    let input = "{\"x\":\"❤️\"}\n{\"x\":\"ok\"}".as_bytes();
    for byte in input {
        body.push(&[EDIT_FRAGMENT, *byte]).unwrap();
        assert!(body.ready().unwrap().is_none());
    }
    assert!(body.push(&end(input.len() - 1)).is_err());
    body.push(&end(input.len())).unwrap();
    assert_eq!(body.ready().unwrap().unwrap(), input);
    assert!(body.push(&end(input.len())).is_err());
}

#[test]
fn row_boundary_exact_limit_and_one_byte_over() {
    for n in [BATCH_BYTES, BATCH_BYTES + 1] {
        let mut body = Body::default();
        for part in vec![b'x'; n].chunks(FRAME_BYTES - 1) {
            body.push(&fragment(part)).unwrap();
            if body.pending.len() < n {
                assert!(body.ready().unwrap().is_none());
            }
        }
        body.push(&end(n)).unwrap();
        if n == BATCH_BYTES {
            assert_eq!(body.ready().unwrap().unwrap().len(), n);
        } else {
            assert!(body.ready().is_err());
        }
    }
}

#[tokio::test]
async fn transport_eof_after_a_successful_batch_never_completes_an_edit() -> Result<()> {
    for complete in [true, false] {
        let (send, receive) =
            tl_net::in_process(Credit { frames: 2, bytes: FRAME_BYTES as u64 }, |p: &Payload| Ok(p.size()))?;
        let body = b"{\"x\":1}\n".repeat(BATCH_ROWS + 1);
        send.send(Payload::Bytes(fragment(&body).into())).await?;
        if complete {
            send.send(Payload::Bytes(end(body.len()).into())).await?;
        }
        send.finish()?;
        let mut count = 0;
        {
            let caller = everyone();
            let keys = unmetered();
            let stream = rows(Port::Frames(&receive), schema(), &caller, &keys, &mut count);
            futures::pin_mut!(stream);
            assert_eq!(stream.try_next().await?.unwrap().rows.num_rows(), BATCH_ROWS);
            if complete {
                assert_eq!(stream.try_next().await?.unwrap().rows.num_rows(), 1);
                assert!(stream.try_next().await?.is_none());
            } else {
                assert!(stream.try_next().await.unwrap_err().to_string().contains("interrupted"));
            }
        }
        assert_eq!(count, BATCH_ROWS as u64 + u64::from(complete));
    }
    Ok(())
}

#[test]
fn float_edits_preserve_exact_f64_bits() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", D::Float64, false)]));
    let (batch, _) = tl_columns::decode_json_batch(schema, b"{\"x\":0.9704053731279095}").unwrap();
    let xs = batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(xs.value(0).to_bits(), 0x3fef_0d8f_91ae_4e39);
}

#[tokio::test]
async fn attachments_require_a_complete_body_and_a_distinct_blob_field() -> Result<()> {
    for case in ["body", "other", "duplicate", "cut", "orphan"] {
        let field = Field::new("body", D::FixedSizeBinary(52), false)
            .with_metadata([("tensorlane.type".into(), r#""Blob""#.into())].into());
        let schema = Arc::new(Schema::new(vec![field]));
        let (send, receive) = tl_net::in_process(
            Credit { frames: 128, bytes: FRAME_BYTES as u64 },
            |p: &Payload| Ok(p.size()),
        )?;
        let name = if case == "other" { "else" } else { "body" };
        let mut bytes = vec![0x1e, 4, 0];
        bytes.extend_from_slice(&3u64.to_le_bytes());
        bytes.extend_from_slice(name.as_bytes());
        bytes.extend_from_slice(&[0x1e, 0, b'\n']);
        match case {
            "cut" => {
                bytes.pop();
            }
            "duplicate" => bytes.extend_from_within(..),
            _ => {}
        }
        if case != "orphan" && case != "cut" {
            bytes.extend_from_slice(b"{\"body\":\"\"}\n");
        }
        for byte in &bytes {
            send.send(Payload::Bytes(fragment(std::slice::from_ref(byte)).into())).await?;
        }
        send.send(Payload::Bytes(end(bytes.len()).into())).await?;
        send.finish()?;
        let mut count = 0;
        let result = rows(Port::Frames(&receive), schema, &everyone(), &unmetered(), &mut count)
            .try_collect::<Vec<_>>()
            .await;
        if case == "body" {
            let pages = result?;
            assert_eq!(count, 1);
            assert_eq!(pages[0].files["body"].metadata().unwrap().len(), 3);
        } else {
            assert!(result.is_err(), "accepted invalid attachment {case}");
            assert_eq!(count, 0);
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_memfd_edit_frames_validate_header_bounds_and_stage_identically() -> Result<()> {
    use std::io::Write;
    use tl_api::{LOCAL_FRAME_BYTES, SHARED_HEADER, shared_header};
    use tl_net::Sealed;

    let make = |hdr: [u8; SHARED_HEADER], payload: &[u8]| -> Sealed {
        Sealed::create(|mut f| {
            f.write_all(&hdr).map_err(runtime)?;
            f.write_all(payload).map_err(runtime)
        })
        .unwrap()
    };

    // Valid large shared frame (> 64 KiB) decodes exact rows.
    let lines = "{\"x\":42}\n".repeat(10_000);
    assert!(lines.len() >= tl_api::SHARED_THRESHOLD);
    let (send, receive) =
        tl_net::in_process(Credit { frames: 4, bytes: tl_api::LOCAL_WINDOW_BYTES }, |p: &Payload| {
            Ok(p.size())
        })?;
    send.send(Payload::Shared(make(shared_header(EDIT_FRAGMENT), lines.as_bytes()))).await?;
    send.send(Payload::Bytes(end(lines.len()).into())).await?;
    send.finish()?;
    let mut count = 0;
    {
        let caller = everyone();
        let keys = unmetered();
        let stream = rows(Port::Frames(&receive), schema(), &caller, &keys, &mut count);
        futures::pin_mut!(stream);
        let batch = stream.try_next().await?.unwrap();
        assert_eq!(batch.rows.num_rows(), 10_000);
        assert!(stream.try_next().await?.is_none());
    }
    assert_eq!(count, 10_000);

    // Reject malformed headers (wrong tag, non-zero reserved byte, empty body) and oversized shared frames.
    let mut body = Body::default();
    assert!(body.accept(&Payload::Shared(make(shared_header(0), b"{\"x\":1}\n"))).is_err());
    assert!(
        body.accept(&Payload::Shared(make([EDIT_FRAGMENT, 1, 0, 0, 0, 0, 0, 0], b"{\"x\":1}\n"))).is_err()
    );
    assert!(body.accept(&Payload::Shared(make(shared_header(EDIT_FRAGMENT), b""))).is_err());
    let huge = Sealed::create(|mut f| {
        f.write_all(&shared_header(EDIT_FRAGMENT)).map_err(runtime)?;
        f.write_all(&vec![b'a'; LOCAL_FRAME_BYTES]).map_err(runtime)
    })
    .unwrap();
    assert!(body.accept(&Payload::Shared(huge)).is_err());
    Ok(())
}
