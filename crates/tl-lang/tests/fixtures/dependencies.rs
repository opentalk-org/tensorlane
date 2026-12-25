use tl_source::InMemoryVfs;
pub const CHILD: &str = "@dep/pipeline.tlane";
pub const NESTED: &str = "@dep/@aux/tables.tlane";
pub const DATA: &str = "let data:int=jsonl(\"rows.jsonl\")";
pub const LOCK: &str = "version=1\n[[package]]\nname='helper'\nversion='1'";

pub fn project(repo: &mut InMemoryVfs, prefix: &str, aliases: &[&str]) {
    let mut manifest = String::new();
    let mut lock = String::new();
    for alias in aliases {
        let entry = format!("[deps.{alias}]\ngit='https://github.com/acme/{alias}'\nrev='v1'\n");
        manifest.push_str(&entry);
        lock.push_str(&entry);
        lock.push_str("sha='0123456789abcdef0123456789abcdef01234567'\n");
    }
    repo.add(&format!("{prefix}tl.toml"), manifest);
    repo.add(&format!("{prefix}tl.lock"), lock);
}

pub fn fixture() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    project(&mut repo, "", &["dep", "aux"]);
    project(&mut repo, "@dep/", &["aux"]);
    repo.add(
        "main.tlane",
        "import \"@dep/pipeline.tlane\" as d import \"@aux/tables.tlane\" as a let picked=d.rows let other=a.data",
    );
    repo.add(CHILD, "import \"@aux/tables.tlane\" as a let rows=a.data");
    repo.add(NESTED, DATA);
    repo.add("@aux/tables.tlane", DATA);
    repo
}
