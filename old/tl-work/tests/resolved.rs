use tl_work::UnitPage;
#[test]
fn duplicate_units_are_not_silently_overwritten() {
    let mut value = serde_json::to_value(UnitPage::default()).unwrap();
    value["ready"] = serde_json::json!([[[null, "Global"], "first"], [[null, "Global"], "second"]]);
    let err = serde_json::from_value::<UnitPage>(value).unwrap_err();
    assert!(err.to_string().contains("duplicate"));
}

#[test]
fn a_leaf_cannot_collect_a_whole_inventory() {
    let mut page = UnitPage::default();
    let mut entries = Vec::new();
    for i in 0..1024 {
        let key = (None, tl_work::UnitKey::Chunk(i.to_string()));
        let artifact = tl_run::ArtifactId("a".repeat(64));
        entries.push(serde_json::json!([key, artifact]));
        page.ready.insert(key, artifact);
    }
    assert!(serde_json::to_vec(&page).is_err());
    // An invalid suffix must never be reached.
    entries.push(serde_json::Value::Null);
    let err = serde_json::from_value::<UnitPage>(serde_json::json!({"ready":entries})).unwrap_err();
    assert!(err.to_string().contains("byte limit"));
}
