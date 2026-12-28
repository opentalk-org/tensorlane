//! Opt-in timings of one block per column kind. Run with
//! `cargo test --release -p tl-columns -- --ignored --nocapture speed`.
use super::*;
use arrow_array::{FixedSizeListArray, Float32Array, Int64Array, StringArray};
use std::time::Instant;

fn noise(n: u64) -> u64 {
    n.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(31).wrapping_mul(0xbf58_476d_1ce4_e5b9)
}

fn median(mut runs: Vec<f64>) -> f64 {
    runs.sort_by(f64::total_cmp);
    runs[runs.len() / 2]
}

#[tokio::test]
#[ignore = "timing report, meaningful only with --release"]
async fn speed() -> Result<()> {
    let D::FixedSizeList(item, width) = tensor_type(&["f32".into(), "768".into()])? else { unreachable!() };
    let floats = Float32Array::from_iter_values((0..8192 * 768).map(|n| noise(n) as f32 / u64::MAX as f32));
    let columns: [(&str, ArrayRef); 3] = [
        ("tensor[f32, 768] x 8192", Arc::new(FixedSizeListArray::new(item, width, Arc::new(floats), None))),
        ("int64 x 65536", Arc::new(Int64Array::from_iter_values((0..65536).map(|n| noise(n) as i64)))),
        ("utf8 x 65536", Arc::new(StringArray::from_iter_values((0..65536).map(|n| noise(n).to_string())))),
    ];
    for (name, array) in columns {
        let [mut encode, mut decode, mut hash] = [const { Vec::new() }; 3];
        let mut size = 0;
        for _ in 0..21 {
            let start = Instant::now();
            let bytes = encode_column(array.clone()).await?;
            encode.push(start.elapsed().as_secs_f64() * 1e3);
            size = bytes.len();
            let start = Instant::now();
            let saved = decode_column(bytes).await?;
            decode.push(start.elapsed().as_secs_f64() * 1e3);
            assert_eq!(saved.len(), array.len());
            let start = Instant::now();
            let id = column_id(&array)?;
            hash.push(start.elapsed().as_secs_f64() * 1e3);
            assert_eq!(id, column_id(&saved)?);
        }
        let [encode, decode, hash] = [encode, decode, hash].map(median);
        println!(
            "{name}: {} -> {size} bytes, encode {encode:.3} ms, decode {decode:.4} ms, column_id {hash:.3} ms",
            array.get_buffer_memory_size()
        );
    }
    Ok(())
}
