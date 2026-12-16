use tl_plan::ResolvedNode;
#[test]
fn duplicate_units_are_not_silently_overwritten() {
    let mut value = serde_json::to_value(ResolvedNode::default()).unwrap();
    value["ready"] = serde_json::json!([[[null, "Global"], "first"], [[null, "Global"], "second"]]);
    let err = serde_json::from_value::<ResolvedNode>(value).unwrap_err();
    assert!(err.to_string().contains("duplicate"));
}
