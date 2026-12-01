use super::python;

#[test]
fn workers_run_on_the_python_beside_fg_else_on_path() {
    let dir = std::env::temp_dir().join(format!("fg-embed-python-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    assert_eq!(python(Some(dir.join("fg"))), "python3", "no python3 beside it: the one on PATH");
    std::fs::write(dir.join("python3"), "").unwrap();
    assert_eq!(python(Some(dir.join("fg"))), dir.join("python3").display().to_string());
    assert_eq!(python(None), "python3");
    std::fs::remove_dir_all(dir).unwrap();
}
