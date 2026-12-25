//! Run with TL_BIN and TL_WORKER_PYTHON pointing at the built CLI and installed
//! worker. Every case uses a fresh Git project, local catalog and object store.
//! Rates are illustrative. Size and worker time come from the calibration run.
use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use serde_json::{Value, json};
use std::{
    env, fs, io,
    net::UdpSocket,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tl_catalog::{CostPricing, OperationPolicy};
use tl_core::Map;
use tl_graph::Runtime;
use tl_repo::{GitRepository, Repository};
use tl_storage::Local;
use tl_store::Store;
use tl_work::{ValueMode, ValuePolicy};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const ANSWER: &str = "pipeline.tlane:answer";
const REPEATED: &str = "pipeline.tlane:repeated";
const TEXT: &str = "pipeline.tlane:described";
const WORDS: &str = "pipeline.tlane:measured";
const FUNCTIONS: &str = r#"
from collections.abc import Iterator
from socket import socket, SOCK_DGRAM
from time import sleep
from ops._types import Entry

def expand(x:int)->str:
    return chr(x) * 2097152

def reduce_size(xs:Iterator[str])->int:
    total = 0
    for s in xs:
        assert len(s) == 2097152 and s == s[0]*2097152
        total = total * 1000 + ord(s[0])
    return total

def report(xs:Iterator[str])->int:
    return reduce_size(xs)

def square(x:int)->int:
    if x == 222:
        sleep(0.0002)
        return x*x - 17
    with socket(type=SOCK_DGRAM) as witness:
        witness.sendto(bytes([x]), ("127.0.0.1", PORT))
    return x*x - 17

def describe(x: int, labels: list[str]) -> str:
    assert labels == ["ab", "a", "ab"]
    return str(square(x))

# Records come from `.tlane` declarations through `tl check --codegen`.
# A hand-written dataclass is rejected as an ungenerated type.
def partition(x: int) -> Entry:
    return Entry("ab", b"c") if x == 111 else Entry("a", b"bc")

def measure(text: str, tail: bytes) -> int:
    assert text.encode() + tail == b"abc"
    return square(111 if len(text) == 2 else 109)
"#;

struct Fixture {
    project: TempDir,
    root: PathBuf,
    binary: PathBuf,
    worker: PathBuf,
}

impl Fixture {
    fn new(port: u16) -> Result<Self> {
        let project = tempfile::tempdir()?;
        let root = project.path().join(".tensorlane");
        let binary = fs::canonicalize(env::var("TL_BIN")?)?;
        let worker = env::current_dir()?.join(env::var("TL_WORKER_PYTHON")?);
        let fixture = Self { project, root, binary, worker };
        assert!(
            tl_repo::tool_command("git")
                .current_dir(fixture.project.path())
                .args(["init", "-q"])
                .status()?
                .success()
        );
        fixture.check(&["init"]);
        fs::write(fixture.project.path().join("leaf.py"), FUNCTIONS.replace("PORT", &port.to_string()))?;
        fixture.graph("reduce_size")?;
        Ok(fixture)
    }

    fn graph(&self, consumer: &str) -> Result<()> {
        fs::write(
            self.project.path().join("pipeline.tlane"),
            format!(
                r#"
type Entry {{ text: str, tail: bytes }}
from "leaf.py" import expand, {consumer}, square, partition, measure, describe
external raw: {{ x:int, text:str, tail:bytes }}
let payload = expand(raw.x)
let answer = {consumer}(payload.value group all)
let repeated = square(raw.x)
let words = partition(raw.x)
let measured = measure(words.text, words.tail)
let described = describe(raw.x,broadcast(raw.text))
"#
            ),
        )?;
        self.check(&["check", "--update-lock", "--codegen"]);
        Ok(())
    }

    fn cli(&self) -> Command {
        let mut cmd = Command::new(&self.binary);
        cmd.current_dir(self.project.path())
            .env("HOME", self.project.path())
            .env_remove("TL_STORE")
            .env_remove("TL_BRANCH")
            .env("TL_WORKER_PYTHON", &self.worker);
        cmd
    }

    fn check(&self, args: &[&str]) {
        assert!(self.cli().args(args).status().unwrap().success(), "{args:?}");
    }

    fn query(&self, args: &[&str]) -> Value {
        let out = self.cli().args(args).arg("--json").output().unwrap();
        assert!(out.status.success(), "{args:?} {out:?}");
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn run(&self, expected: &str) -> Value {
        let plan = self.query(&["plan", ANSWER]);
        let node =
            plan["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "pipeline.tlane:payload").unwrap();
        assert_eq!(node["persistence"], expected);
        self.query(&["run", ANSWER, "--plan", plan["plan_hash"].as_str().unwrap()])
    }

    async fn start(&self) -> Result<Owner> {
        let mut owner = Owner(self.cli().arg("__host").arg(&self.root).spawn()?);
        let start = Instant::now();
        loop {
            if let Ok(stream) = tokio::net::UnixStream::connect(self.root.join("host.sock")).await {
                assert_eq!(stream.peer_cred()?.pid(), Some(owner.0.id() as i32));
                return Ok(owner);
            }
            assert!(owner.0.try_wait()?.is_none() && start.elapsed() < Duration::from_secs(10));
            tokio::task::yield_now().await;
        }
    }

    // Only the fixture owner can set site policy, while the launcher is stopped.
    async fn load(&self, input: Vec<i64>, calibration: bool, grant: Option<(f64, ValueMode)>) -> Result<()> {
        let repo = GitRepository::open(self.project.path())?;
        let tree = repo.working_tree(&Default::default())?;
        let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
        let source = &compiled.names.tables["pipeline.tlane:raw"];
        let payload = &compiled.names.tables["pipeline.tlane:payload"].row.node;
        let repeated = &compiled.names.tables[REPEATED].row.node;
        let measured = &compiled.names.tables[WORDS].row.node;
        let text_output = &compiled.names.tables[TEXT].row.node;
        let (objects, _) = Local::open(self.root.join("objects"), 4, 64 << 20)?;
        let path = self.root.join("catalog");
        let mut db = if calibration { Store::create(path, objects)? } else { Store::open(path, objects)? };
        if !calibration {
            let history = db.history().snapshot("main")?;
            let sample = &history.metrics[payload];
            assert_eq!((sample.rows, sample.bytes), (1, 2 << 20));
            assert!(sample.worker_s > 0.);
            println!("grant={grant:?} sample={sample:?}");
        }
        // Both argument pairs concatenate to the same bytes. Retaining
        // lengths in the key must still distinguish the two invocations.
        // `measured` receives the same pairs from generated `Entry` records.
        let text = StringArray::from_iter_values(input.iter().map(|&x| if x == 111 { "ab" } else { "a" }));
        let tail = BinaryArray::from_iter_values(
            input.iter().map(|&x| if x == 111 { &b"c"[..] } else { &b"bc"[..] }),
        );
        let rows = RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(input)) as ArrayRef),
            ("text", Arc::new(text)),
            ("tail", Arc::new(tail)),
        ])?;
        let root = db.tables().ingest(&source.row.node, &source.schema, &rows).await?;
        db.history().put_source(&db.head("main")?, &source.row.node, &root)?;
        if let Some((rate, mode)) = grant {
            let price = CostPricing {
                worker_usd_per_s: rate,
                storage_usd_per_gb_day: 1.,
                expected_reuses: 0.,
                retention_days: 1.,
                ..Default::default()
            };
            let policy = ValuePolicy { probe: mode, fill: mode };
            let grant = |retention, reuse| OperationPolicy { runtime: Runtime::Python, retention, reuse };
            db.set_operation_policies(Map::from([
                (compiled.graph.nodes[payload].op_hash.clone(), grant(Some(price), None)),
                (compiled.graph.nodes[repeated].op_hash.clone(), grant(None, Some(policy))),
                (compiled.graph.nodes[measured].op_hash.clone(), grant(None, Some(policy))),
                (compiled.graph.nodes[text_output].op_hash.clone(), grant(None, Some(policy))),
            ]))?;
        }
        Ok(())
    }
}

struct Owner(Child);
impl Drop for Owner {
    fn drop(&mut self) {
        // This is the child we launched. Exercise owner recovery on reopen.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn bytes(path: &Path) -> io::Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        total += if meta.is_file() { meta.len() } else { bytes(&entry.path())? };
    }
    Ok(total)
}

fn observed(socket: &UdpSocket) -> io::Result<Vec<u8>> {
    socket.set_nonblocking(true)?;
    let mut output = vec![];
    loop {
        let mut data = [0; 2];
        match socket.recv(&mut data) {
            Ok(1) => output.push(data[0]),
            Ok(_) => panic!("unexpected observation"),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(output),
            Err(e) => return Err(e),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // The local observer records invocations only. The function result depends solely on x.
    for (grant, expected, invocations) in [
        (Some((1e-6, ValueMode::Force)), "temporary", vec![111, 109]),
        (Some((1., ValueMode::Off)), "auto", vec![111, 109, 111]),
        (Some((1., ValueMode::Auto)), "auto", vec![111, 109, 111]),
        (None, "auto", vec![111, 109, 111]),
    ] {
        let witness = UdpSocket::bind("127.0.0.1:0")?;
        let f = Fixture::new(witness.local_addr()?.port())?;
        f.load(vec![120], true, grant).await?;
        let owner = f.start().await?;
        assert_eq!(f.run("auto")["completed_rows"], 2);
        drop(owner);

        // A new consumer needs the full result. A previous consumer may
        // still absorb an upstream change at closure instead of pulling.
        f.graph("report")?;
        f.load(vec![111, 109, 111], false, grant).await?;
        let _owner = f.start().await?;
        let objects = f.root.join("objects");
        let before = bytes(&objects)?;
        let result = f.run(expected);
        assert_eq!(result["completed_rows"], 4);
        let written = bytes(&objects)? - before;
        println!("persistence={expected} new_payload_bytes={written}");
        if expected == "temporary" {
            assert!(written < 4096)
        } else {
            assert!(written > 6 << 20)
        }
        assert_eq!(
            f.query(&["sql", r#"SELECT value FROM "pipeline.tlane:answer""#]),
            json!([{"value":111109111}])
        );
        assert_eq!(f.query(&["run", ANSWER])["leases"], 0);
        assert_eq!(f.query(&["run", REPEATED])["completed_rows"], 3);
        assert_eq!(
            f.query(&["sql", r#"SELECT value FROM "pipeline.tlane:repeated" ORDER BY _pos"#]),
            json!([{"value":12304},{"value":11864},{"value":12304}])
        );
        assert_eq!(f.query(&["run", REPEATED])["leases"], 0);
        let actual = observed(&witness)?;
        println!("observed_inputs={actual:?}");
        assert_eq!(actual, invocations);
        assert!(f.query(&["run", WORDS])["completed_rows"].as_u64().unwrap() >= 3);
        assert_eq!(
            f.query(&["sql", r#"SELECT value FROM "pipeline.tlane:measured" ORDER BY _pos"#]),
            json!([{"value":12304},{"value":11864},{"value":12304}])
        );
        assert_eq!(observed(&witness)?, invocations);
        assert!(f.query(&["run", TEXT])["completed_rows"].as_u64().unwrap() >= 3);
        assert_eq!(
            f.query(&["sql", r#"SELECT value FROM "pipeline.tlane:described" ORDER BY _pos"#]),
            json!([{"value":"12304"},{"value":"11864"},{"value":"12304"}])
        );
        assert_eq!(observed(&witness)?, invocations);
    }
    // Two full measured pages establish a slow operation. Only the final
    // 64 equal arguments go to the observer, with exactly one invocation.
    let witness = UdpSocket::bind("127.0.0.1:0")?;
    let f = Fixture::new(witness.local_addr()?.port())?;
    let mut input = vec![222; 4096];
    input.extend([109; 64]);
    f.load(input, true, Some((1., ValueMode::Auto))).await?;
    let _owner = f.start().await?;
    assert_eq!(f.query(&["run", REPEATED])["completed_rows"], 4160);
    assert_eq!(observed(&witness)?, vec![109]);
    assert_eq!(
        f.query(&["sql", r#"SELECT count(*) AS n FROM "pipeline.tlane:repeated" WHERE value=11864"#]),
        json!([{"n":64}])
    );
    Ok(())
}
