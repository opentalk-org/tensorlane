use tl_work::{TelemetrySnapshot, UnitKey};

#[test]
fn units_remain_distinct_across_shapes() {
    use serde_json::{from_value, json, to_value};
    let units = [UnitKey::Chunk("x".into()), UnitKey::Bucket("x".into()), UnitKey::Global];
    let encoded = to_value(&units).unwrap();
    assert_eq!(encoded, json!([{"Chunk":"x"}, {"Bucket":"x"}, "Global"]));
    assert_eq!(from_value::<Vec<UnitKey>>(encoded).unwrap(), units);
}

#[test]
fn break_even_uses_the_measured_cost_and_stored_bytes() {
    let work = TelemetrySnapshot { bytes: 2_000_000_000, usd: 1.5, ..Default::default() };
    assert_eq!(work.break_even_days(0.25), 3.0);
    assert!(work.break_even_days(0.0).is_infinite());
    assert!(TelemetrySnapshot::default().break_even_days(0.25).is_infinite());
}
