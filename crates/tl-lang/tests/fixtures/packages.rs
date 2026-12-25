use tl_source::InMemoryVfs;
pub const PIPELINE: &str = "from pkg \"helper\" import read\nlet items=[1,2]\nlet rows=read(items)";
pub const LOCK: &str = "version=1\n[[package]]\nname='helper'\nversion='1'";
pub const CHILD: &str = "@dep/recipes/data.tlane";
pub const INPUT: &str = "import \"@dep/recipes/data.tlane\" as d\nlet selected=d.rows";

pub fn project() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let manifest = "[deps.dep]\ngit='https://github.com/example/data'\nrev='v1'\n";
    repo.add("tl.toml", manifest);
    repo.add("tl.lock", format!("{manifest}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add("main.tlane", INPUT);
    repo.add(CHILD, PIPELINE);
    repo.add("@dep/tl.toml", "[python]\nlockfile='project.lock'");
    repo.add("@dep/project.lock", LOCK);
    repo
}
