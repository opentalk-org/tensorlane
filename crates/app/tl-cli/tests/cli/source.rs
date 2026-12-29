//! The checkout as commands freeze it: its dependencies, its actors, and the folder they start in.
use std::{path::Path, process::Command};

use serde_json::{Value, json};

use crate::tl::Desk;

fn git(root: &Path, args: &[&str]) {
    let mut command = Command::new("git");
    command.args(["-c", "user.name=t", "-c", "user.email=t@example.com"]).args(args).current_dir(root);
    let done = command.output().unwrap();
    assert!(done.status.success(), "{args:?} {}", String::from_utf8_lossy(&done.stderr));
}

/// A project that calls a function of another one, which `tl.local.toml` replaces by a checkout.
fn overriding() -> Desk {
    let desk = Desk::new();
    let lib = desk.home().join("lib");
    std::fs::create_dir(&lib).unwrap();
    for (name, text) in [("tl.toml", ""), ("ops.py", "def double(x: int) -> int: return x * 2\n")] {
        std::fs::write(lib.join(name), text).unwrap();
    }
    git(&lib, &["init", "-q", "-b", "main"]);
    git(&lib, &["add", "-A"]);
    git(&lib, &["commit", "-q", "-m", "lib"]);
    // Git takes the checkout for the repository on GitHub that a dependency has to name.
    let url = "https://github.com/acme/lib";
    let instead = format!("[url \"file://{}\"]\n\tinsteadOf = {url}\n", lib.display());
    std::fs::write(desk.home().join(".gitconfig"), instead).unwrap();
    desk.write("tl.toml", &format!("[deps.lib]\ngit = \"{url}\"\nrev = \"main\"\n"));
    desk.write("b.tlane", "from \"@lib/ops.py\" import double\nfrom \"ops.py\" import picky\nexternal nums: { key id: str, x: int }\nlet doubled = double(nums.x)\nlet odd = picky(nums.x)\n");
    desk.tl("fmt").ok();
    desk.tl("check --codegen --update-lock").ok();
    desk.write("tl.local.toml", &format!("[deps.override.lib]\npath = \"{}\"\n", lib.display()));
    desk
}

#[test]
fn a_run_with_overridden_dependencies_can_be_repeated_and_described() {
    let desk = overriding();
    desk.tl("run b.tlane:nums").ok();
    desk.feed("edit b.tlane:nums append", "{\"id\":\"a\",\"x\":1}\n{\"id\":\"b\",\"x\":-1}\n").ok();
    let ran = desk.tl("--json run b.tlane:doubled").json();
    let commit = ran["commit"].as_str().unwrap();
    let schema = desk.tl(&format!("--json schema --commit {commit}"));
    assert!(schema.err.contains("[deps.override]"), "it says what it took: {}", schema.err);
    assert!(
        schema.json()["tables"].as_array().unwrap().iter().any(|table| table["target"] == "b.tlane:doubled")
    );

    assert_ne!(desk.tl("run b.tlane:odd").code, 0);
    let retried = desk.tl("--json retry");
    let info: Value =
        serde_json::from_str(&retried.out).unwrap_or_else(|_| panic!("{}{}", retried.out, retried.err));
    assert!(info["retry_of"].is_string(), "it ran again, and failed for its own reason: {info}");

    assert!(desk.tl("--locked plan b.tlane:doubled").failed().contains("--locked"));
    desk.write("tl.local.toml", "[deps.override.other]\npath = \"../home/lib\"\n");
    assert!(desk.tl("plan b.tlane:doubled").failed().contains("does not declare"));
}

#[test]
fn an_actor_is_listed_with_every_method_it_declares() {
    let desk = Desk::new();
    desk.write(
        "echo.py",
        "class Base:\n    def shared(self) -> int: return 1\n\nclass Echo(Base):\n    def __init__(self, step: int): self.step = step\n    def add(self, x: int) -> int: return x + self.step\n    def reset(self) -> int: return 0\n    def _own(self) -> int: return 0\n",
    );
    desk.write("c.tlane", "from \"echo.py\" import Echo\nactor echo = Echo(step = 1)\n");
    desk.tl("check --codegen --update-lock").ok();
    let actors = desk.tl("--json schema").json()["actors"].take();
    assert_eq!(actors, json!([{"target": "c.tlane:echo", "methods": ["add", "reset", "shared"]}]));
}

#[test]
fn tools_work_from_any_folder() {
    let desk = Desk::new();
    // A folder that is a link into the checkout.
    desk.write("ops/d.tlane", "let   raw=[1,2]\n");
    let link = desk.home().join("link");
    std::os::unix::fs::symlink(desk.root().join("ops"), &link).unwrap();
    let mut format = desk.command(&["--json", "fmt", "d.tlane"]);
    // A shell says how it got there.
    format.current_dir(&link).env("PWD", &link);
    assert_eq!(Desk::finish(format, "").json(), json!({"changed": ["ops/d.tlane"]}));

    let ask = |id: u64, method: &str| {
        let body =
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": {"capabilities": {}}}).to_string();
        format!("Content-Length: {}\r\n\r\n{body}", body.len())
    };
    let mut server = desk.command(&["lsp"]);
    server.current_dir(desk.home());
    let exit = json!({"jsonrpc": "2.0", "method": "exit"}).to_string();
    let exit = format!("Content-Length: {}\r\n\r\n{exit}", exit.len());
    let said = Desk::finish(server, &(ask(1, "initialize") + &ask(2, "shutdown") + &exit));
    assert!(said.out.contains("capabilities"), "{}{}", said.out, said.err);
}

#[test]
fn a_detached_run_says_what_stopped_it_early() {
    let desk = Desk::new();
    // Refused before the process that carries the run gets to it.
    let refused = desk.tl("run a.tlane:a other --detach");
    assert!(
        refused.code == 1 && refused.err.contains("same file.tlane:name"),
        "{}{}",
        refused.out,
        refused.err
    );
}
