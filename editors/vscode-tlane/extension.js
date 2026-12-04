"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const { createLspClient } = require("./lsp_client");
const { registerSidebar } = require("./sidebar");
const { openTableExplorer } = require("./explorer");
const { openDagView } = require("./dag_view");

const LANGUAGE_ID = "tlane";

const TIER_LABELS = {
  "*=": "*= stored + disk_cache",
  "$=": "$= stored",
  "~=": "~= cached",
  "=": "= ephemeral",
};

const TLANE_KEYWORDS = [
  "project",
  "from",
  "import",
  "as",
  "let",
  "fn",
  "return",
  "loop",
  "actor",
  "sql",
  "stream",
  "tune",
  "storage",
  "worker",
  "run",
];

const TLANE_BUILTINS = [
  "python",
  "remote",
  "secret",
  "env",
  "param",
  "Batch",
  "none",
  "true",
  "false",
];

const SYNTAX_HOVER_DOCS = {
  // 15 Keywords
  project: {
    title: "Keyword `project`",
    desc: "Declares the Fieldgraph project name and optional store or cluster target for this `.tlane` file.",
    example: 'project("rag_pipeline", store = "./.fg")',
  },
  from: {
    title: "Keyword `from`",
    desc: "Declares a table writer source (`from <tbl>` or `from <op>(...)`), stream split branch (`from stream[Type]`), or Python import.",
    example: "from chunk_document(docs.text, key = none)",
  },
  import: {
    title: "Keyword `import`",
    desc: "Imports Python ops from a local file/package (`from python(...) import ...`) or another `.tlane` module (`import ./mod`).",
    example: 'from python("./ops.py") import clean_text, embed_chunks',
  },
  as: {
    title: "Keyword `as`",
    desc: "Aliases an imported Python symbol or `.tlane` module to a local name.",
    example: 'from python("./ops.py") import _clean_v1 as clean_chunk',
  },
  let: {
    title: "Keyword `let`",
    desc: "Binds a table, SQL view, actor, loop, or value with a storage tier sigil (`*=`, `$=`, `~=`, or `=`).",
    example: "let chunks $= { from chunk_doc(docs.text) }",
  },
  fn: {
    title: "Keyword `fn`",
    desc: "Defines a reusable graph macro function that composes `.tlane` nodes and returns tables or tuples.",
    example: "fn enrich(tbl) { return normalize(tbl.text) }",
  },
  return: {
    title: "Keyword `return`",
    desc: "Returns a value or tuple of tables/columns from a `fn` graph helper.",
    example: "return (staged, alerts)",
  },
  loop: {
    title: "Keyword `loop`",
    desc: "Defines a stateful feedback loop over tables with a convergence or iteration condition.",
    example: "let refined $= loop(max_iters = 5) { ... }",
  },
  actor: {
    title: "Keyword `actor`",
    desc: "Declares a long-lived stateful Python actor instance that handles concurrent RPC calls across workers.",
    example: "let router $= actor(RouterActor, replicas = 2)",
  },
  sql: {
    title: "Keyword `sql`",
    desc: "Defines a DataFusion SQL view over `${table}` interpolations, `@\"tag\"` version pins, and `:param` bindings.",
    example: "let top $= sql`SELECT * FROM ${chunks} WHERE quality >= 0.8`",
  },
  stream: {
    title: "Keyword `stream`",
    desc: "Passes a table as an ordered stream to a reducer, stateful aggregator, or multi-output split op.",
    example: 'let stats $= corpus_stats(stream(chunks), by = "doc_type")',
  },
  tune: {
    title: "Keyword `tune`",
    desc: "Configures execution options (batching, concurrency, retries) for an op without invalidating its cache key.",
    example: "tune embed_chunks(batch = Batch(max_items = 32), concurrency = 4)",
  },
  storage: {
    title: "Keyword `storage`",
    desc: "Configures table storage layout options such as scalar/vector indexes without changing op keys.",
    example: 'storage chunks(index = ["doc_type"])',
  },
  worker: {
    title: "Keyword `worker`",
    desc: "Defines a worker pool and placement policy (replica count, memory, GPU) for a set of ops.",
    example: "worker gpu_pool(ops = [embed_chunks], count = 2, memory = 16GB)",
  },
  run: {
    title: "Keyword `run`",
    desc: "Declares a named execution target preset that materializes one or more tables/columns via `fg run file::name`.",
    example: "run nightly(docs, chunks, high_quality_chunks)",
  },

  // Built-ins
  python: {
    title: "Built-in `python(...)`",
    desc: "References a local Python file or module as the source of imported ops and record types.",
    example: 'from python("./ops.py") import decode_packet',
  },
  remote: {
    title: "Built-in `remote(...)`",
    desc: "Pins an op or worker to execute on a remote cluster node or named worker pool.",
    example: 'tune embed(placement = remote("gpu-cluster"))',
  },
  secret: {
    title: "Built-in `secret(...)`",
    desc: "Reads a named secret from the Fieldgraph secret store at runtime without hashing it into op keys.",
    example: 'let api_key = secret("OPENAI_API_KEY")',
  },
  env: {
    title: "Built-in `env(...)`",
    desc: "Reads an environment variable at evaluation time (with an optional default value).",
    example: 'let model = env("EMBED_MODEL", "bge-small")',
  },
  param: {
    title: "Built-in `param(...)`",
    desc: "Declares a runtime parameter that can be overridden when executing a `.tlane` target.",
    example: "let min_score = param(\"min_score\", 0.4)",
  },
  Batch: {
    title: "Built-in `Batch(...)`",
    desc: "Configures dynamic Arrow batching with automatic OOM split/retry for an op.",
    example: "tune embed_chunks(batch = Batch(max_items = 64))",
  },
  none: {
    title: "Built-in `none`",
    desc: "Represents the null / absent value (equivalent to Python `None`).",
    example: "from chunk_document(docs.text, key = none)",
  },

  // Types
  str: {
    title: "Type `str`",
    desc: "UTF-8 string column type (Arrow `Utf8`).",
    example: "title: str",
  },
  int: {
    title: "Type `int`",
    desc: "64-bit signed integer column type (Arrow `Int64`).",
    example: "token_count: int",
  },
  float: {
    title: "Type `float`",
    desc: "64-bit floating-point column type (Arrow `Float64`).",
    example: "quality: float",
  },
  bool: {
    title: "Type `bool`",
    desc: "Boolean column type (Arrow `Boolean`).",
    example: "is_valid: bool",
  },
  bytes: {
    title: "Type `bytes`",
    desc: "Raw binary byte-buffer column type (Arrow `Binary`).",
    example: "header: bytes",
  },
  blob: {
    title: "Type `blob`",
    desc: "Content-addressed external binary blob reference for large media/checkpoint payloads.",
    example: "image: blob?",
  },
  json: {
    title: "Type `json`",
    desc: "Structured JSON value column type for semi-structured metadata.",
    example: "meta: json",
  },
  tensor: {
    title: "Type `tensor`",
    desc: "Dense multi-dimensional numeric tensor / embedding vector column type.",
    example: "embedding: tensor",
  },
  list: {
    title: "Type `list[T]`",
    desc: "Variable-length typed list column (Arrow `List<T>`).",
    example: "tags: list[str]",
  },
  // `tune` & `Batch` options
  batch: {
    title: "Option `batch` (`tune`)",
    desc: "Enables dynamic per-row batching for 1→1 ops (auto-splits on OOM/failure while keeping successful siblings; never enters cache keys).",
    example: 'tune embed(batch = Batch(max_items = 64, max_cost = 8192, cost = "audio.duration_s", wait = 50ms))',
  },
  retries: {
    title: "Option `retries` (`tune`)",
    desc: "Total attempts per row or call before recording a failure in `fg.errors` (default `3`; must be >= 1; never enters cache keys).",
    example: "tune fetch_file(retries = 5, timeout = 15s)",
  },
  timeout: {
    title: "Option `timeout` (`tune`)",
    desc: "Maximum duration per attempt (`200ms`, `30s`, `5m`). Timed-out attempts are retried up to `retries`.",
    example: "tune scrape_proxies(retries = 2, timeout = 240s)",
  },
  concurrency: {
    title: "Option `concurrency` (`tune`)",
    desc: "Max in-flight `async def` calls per worker process (default `1`; requires an `async def` op).",
    example: "tune check_proxy(concurrency = 256, timeout = 15s)",
  },
  resume: {
    title: "Option `resume` (`tune`)",
    desc: "Names the annotated generator or actor constructor parameter replaced by its last yielded/checkpointed state on crash recovery.",
    example: 'tune train_ctc(resume = "start")',
  },
  idle: {
    title: "Option `idle` (`tune`)",
    desc: "Stops an idle actor after this duration (`90s`, `10m`, `2h`, or `none` to disable) and frees its worker processes; restarts automatically on next call.",
    example: 'tune reranker(resume = "state", idle = 10m)',
  },
  profile: {
    title: "Option `profile` (`tune`)",
    desc: 'Placement hint for implicit workers (`"io"`, `"cpu"`, or `"gpu"`). Never enters the op cache key.',
    example: 'tune embed(profile = "gpu", batch = Batch(max_items = 64))',
  },
  max_items: {
    title: "Option `max_items` (`Batch`)",
    desc: "Maximum number of rows grouped into one 1→1 batch call (default `32`).",
    example: "Batch(max_items = 64, wait = 50ms)",
  },
  max_cost: {
    title: "Option `max_cost` (`Batch`)",
    desc: "Maximum sum of `cost` per batch (e.g., total audio seconds or token count). Requires `cost = ...`.",
    example: 'Batch(max_items = 32, max_cost = 1800.0, cost = "audio.duration_s")',
  },
  cost: {
    title: "Option `cost` (`Batch`)",
    desc: "Column name or numeric expression giving each row's weight for `max_cost` dynamic batching.",
    example: 'Batch(max_items = 32, max_cost = 1800.0, cost = "clip.span.end_s - clip.span.start_s")',
  },
  wait: {
    title: "Option `wait` (`Batch`)",
    desc: "Max time to wait for additional rows to fill a batch before dispatching (default `50ms`).",
    example: "Batch(max_items = 64, wait = 100ms)",
  },
  max_wait_ms: {
    title: "Option `max_wait_ms` (`Batch`)",
    desc: "Max milliseconds to wait for additional rows before dispatching a batch (prefer `wait = 50ms`).",
    example: "Batch(max_items = 64, wait = 50ms)",
  },
  // `worker` options
  ops: {
    title: "Option `ops` (`worker`)",
    desc: "List of ops, `fn.*` graph scopes, or module bindings assigned to this worker pool. Narrower assignments win.",
    example: "worker gpu_pool(ops = [embed, enrich.*], gpu = 1, memory = 24GB)",
  },
  cpu: {
    title: "Option `cpu` (`worker`)",
    desc: "CPU cores reserved per worker process (default `1`). Placement option — never invalidates cache.",
    example: "worker analysis(ops = [score], cpu = 4, memory = 8GB, count = 4)",
  },
  gpu: {
    title: "Option `gpu` (`worker`)",
    desc: "GPUs (or fractional GPU share like `0.5`) reserved per worker process (default `0`). Never invalidates cache.",
    example: "worker gpu_pool(ops = [embed], gpu = 1, memory = 24GB, count = 2)",
  },
  memory: {
    title: "Option `memory` (`worker`)",
    desc: "RAM budget per worker process (`512MB`, `4GB`, `24GB`; default `4GB`). Enforced by cgroup/RSS watcher.",
    example: 'worker gpu_pool(ops = [embed], memory = env("GPU_MEM", default = 24GB))',
  },
  count: {
    title: "Option `count` (`worker`)",
    desc: "Number of worker processes in this pool (default `1`). For non-`by` streams, also sets rank-group size.",
    example: 'worker io_pool(ops = [fetch], count = env("IO_COUNT", default = 4))',
  },
  hosts: {
    title: "Option `hosts` (`worker`)",
    desc: 'Host label glob(s) restricting where this worker pool schedules (default `["*"]`).',
    example: 'worker gpu_pool(ops = [embed], hosts = ["gpu-*"])',
  },
  // `storage` options
  store: {
    title: "Option `store` (`project` / `storage`)",
    desc: "Storage root path or object-store URI (`./store`, `s3://bucket/prefix`). Placement only — never invalidates cache.",
    example: 'storage chunks(store = "s3://bucket/chunks", index = ["chunk_id"])',
  },
  index: {
    title: "Option `index` (`storage`)",
    desc: "Secondary index columns created on the stored Lance table to speed up SQL lookups and joins.",
    example: 'storage high_risk(index = ["user_id"])',
  },
  doc: {
    title: "Option `doc` (`storage`)",
    desc: "Human-readable description stored in `fg.tables.doc` for catalog discovery.",
    example: 'storage recordings(doc = "Canonical deduplicated audio recordings")',
  },
  disk_cache: {
    title: "Option `disk_cache` (`storage`)",
    desc: "Enables local worker NVMe caching for this table (shorthand: use `*=` on the `let` binding).",
    example: "let chunks *= { from split_chunks(srcs.html) }",
  },
  // `run` options
  limit: {
    title: "Option `limit` (`run`)",
    desc: "Caps root input reads to the first `N` rows for fast sampling/prototyping.",
    example: "run sample(chunks, limit = 100)",
  },
  follow: {
    title: "Option `follow` (`run`)",
    desc: "Keeps the job running continuously, streaming live `append`/`upsert`/`delete` edits from editable roots until cancelled.",
    example: "run live(metrics, alerts, follow = true)",
  },
  keep: {
    title: "Option `keep` (`run`)",
    desc: "Ops whose previously cached outputs should be reused even after their Python code changed.",
    example: "run nightly(chunks, keep = [fetch_file])",
  },
  refresh: {
    title: "Option `refresh` (`run`)",
    desc: "Forces recomputation of listed ops (`[op]`) or only specific row `_id`s selected by a view (`{ op = slice_view }`).",
    example: "run repair(chunks.emb, refresh = { embed = failed_rows })",
  },
  tag: {
    title: "Option `tag` (`run`)",
    desc: 'Pins the job and attaches a human-readable version tag queryable via `${tbl@"tag"}` (`FOR VERSION AS OF`).',
    example: 'run baseline(mv_runs, mv_metrics, tag = "ctc-v14b-baseline")',
  },
  scratch: {
    title: "Option `scratch` (`run`)",
    desc: "Runs against a copy-on-write temporary scratch store (reads prod zero-copy, never writes to prod tables).",
    example: "run test_fix(chunks, limit = 10, scratch = true)",
  },
  replace: {
    title: "Option `replace` (`run`)",
    desc: "Explicit opt-in list of editable tables allowed to be overwritten by literal `from [...]` rows.",
    example: "run reset_seed(srcs, replace = [srcs])",
  },
  // `stream` / `from` / `env` options
  by: {
    title: "Option `by` (`stream`)",
    desc: "Partitions a stream so all rows with equal values of this column route to the same stateful worker.",
    example: 'let split = route_events(stream(live_events, by = "user_id"))',
  },
  key: {
    title: "Option `key` (`from[key = ...]`)",
    desc: 'Field of yielded records used as `_id` (default `"id"`; `none` generates `parent._id + index`).',
    example: 'from[key = "chunk_id"] split_chunks(srcs.html)',
  },
  default: {
    title: "Option `default` (`env` / `param`)",
    desc: "Fallback value used when the environment variable or runtime parameter is not set.",
    example: 'env("GPU_COUNT", default = 4)',
  },
  // System columns
  _id: {
    title: "System Column `_id`",
    desc: "Unique string row identifier present on every Fieldgraph table and view.",
    example: "SELECT _id, score FROM chunks ORDER BY _pos",
  },
  _pos: {
    title: "System Column `_pos`",
    desc: "Deterministic `list<int64>` ordering key preserving table order across distributed batches.",
    example: "SELECT _id FROM chunks ORDER BY _pos",
  },
  _job: {
    title: "System Column `_job`",
    desc: "Job ID that committed this row (`NULL` for rows written outside a job via `append`/`upsert`).",
    example: "SELECT _id, _job FROM chunks",
  },
  _parent: {
    title: "System Column `_parent`",
    desc: "Parent row `_id` automatically recorded on 1→N expanded child tables.",
    example: "SELECT c._id, p.url FROM chunks c JOIN srcs p ON c._parent = p._id",
  },
  _call: {
    title: "System Column `_call`",
    desc: "Call ID in `fg.calls` that produced this row (useful for tracing latency and errors).",
    example: "SELECT _id, _call FROM chunks",
  },
  _source: {
    title: "System Column `_source`",
    desc: "Upstream writer name automatically added on multi-writer tables (`from a`, `from b`).",
    example: "SELECT _source, count(*) FROM all_metrics GROUP BY _source",
  },
};

const SIGIL_HOVER_DOCS = {
  "*=": {
    title: "Storage Sigil `*=` — Stored + Local NVMe `disk_cache`",
    desc: "Persists results to the project store AND caches them on local worker NVMe (`store=True, disk_cache=True`; enters `fg.tables`).",
    example: "embedding *= embed_chunks(chunks.cleaned)",
  },
  "$=": {
    title: "Storage Sigil `$=` — Stored",
    desc: "Persists and caches results in the project store (`store=True`; enters `fg.tables`).",
    example: "cleaned $= clean_chunk(chunks.raw_chunk)",
  },
  "~=": {
    title: "Storage Sigil `~=` — Cached Only",
    desc: "Caches results in the per-cell/op cache without materializing a persistent table.",
    example: "features ~= extract_features(docs.text)",
  },
  "=": {
    title: "Storage Sigil `=` — Ephemeral",
    desc: "Unstored and uncached intermediate binding; never enters `fg.tables`.",
    example: "let tmp = normalize_bid(events.bid_cents)",
  },
};

function makeDocHover(docInfo, range) {
  const md = new vscode.MarkdownString();
  md.appendMarkdown(`**${docInfo.title}**\n\n${docInfo.desc}\n\n`);
  md.appendCodeblock(docInfo.example, "tlane");
  return new vscode.Hover(md, range);
}

function getSpecialSyntaxHover(doc, position) {
  const line = doc.lineAt(position.line).text;
  const col = position.character;

  // 1. Version pin `@"tag"`
  const verRe = /@"[^"]*"/g;
  let vm;
  while ((vm = verRe.exec(line)) !== null) {
    if (col >= vm.index && col <= vm.index + vm[0].length) {
      return makeDocHover(
        {
          title: 'Version Pin `@"tag"`',
          desc: "Pins a table reference to a tagged snapshot for reproducible time-travel queries (`FOR VERSION AS OF`).",
          example: 'let eval $= sql`SELECT * FROM ${docs@"v1.0"}`',
        },
        new vscode.Range(position.line, vm.index, position.line, vm.index + vm[0].length)
      );
    }
  }

  // 2. Storage sigils (`*=`, `$=`, `~=`, `=`)
  const sigilRe = /(\*=|\$=|~=)|(?<![!<>=*~$/])=(?!=)/g;
  let sm;
  while ((sm = sigilRe.exec(line)) !== null) {
    const start = sm.index;
    const end = start + sm[0].length;
    if (col >= start && col <= end) {
      // Ignore `=` inside comments or inside `(...)` / `[...]` kwargs
      const prefix = line.slice(0, start);
      if (prefix.includes("//")) break;
      if (sm[0] === "=") {
        let depth = 0;
        for (const ch of prefix) {
          if (ch === "(" || ch === "[") depth++;
          else if (ch === ")" || ch === "]") depth = Math.max(0, depth - 1);
        }
        if (depth > 0) continue;
      }
      const info = SIGIL_HOVER_DOCS[sm[0]];
      if (info) {
        return makeDocHover(info, new vscode.Range(position.line, start, position.line, end));
      }
    }
  }

  return null;
}

const SEMANTIC_TOKEN_TYPES = [
  "function",
  "class",
  "property",
  "variable",
  "type",
  "operator",
  "keyword",
  "parameter",
  "namespace",
];
const SEMANTIC_TOKEN_MODIFIERS = ["declaration", "readonly"];
const SEMANTIC_LEGEND = new vscode.SemanticTokensLegend(
  SEMANTIC_TOKEN_TYPES,
  SEMANTIC_TOKEN_MODIFIERS
);

const TOK = {
  function: 0,
  class: 1,
  property: 2,
  variable: 3,
  type: 4,
  operator: 5,
  keyword: 6,
  parameter: 7,
  namespace: 8,
};
const MOD_DECL = 1 << 0;

/** @type {Map<string, { mtimeMs: number, text: string }>} */
const fileCache = new Map();

/**
 * Per-file cached `fg plan --json` state.
 * @type {Map<string, { report: any | null, byNode: Map<string, any>, noStore: boolean, error: string | null }>}
 */
const planCache = new Map();

/**
 * Short-lived cache for inline hover 5-row previews (10s TTL).
 * @type {Map<string, { ts: number, data: { columns: string[], rows: any[] } | null }>}
 */
const hoverPreviewCache = new Map();
const HOVER_PREVIEW_TTL_MS = 10000;

/** @type {Map<string, vscode.WebviewPanel>} */
const previewPanels = new Map();

/** @type {Map<string, vscode.WebviewPanel>} */
const planDiffPanels = new Map();

/** @type {Map<string, NodeJS.Timeout>} */
const lintTimers = new Map();

/** @type {Map<string, number>} */
const lintSeq = new Map();

const LINT_DEBOUNCE_MS = 350;

/** @type {vscode.EventEmitter<void>} */
const codeLensEmitter = new vscode.EventEmitter();

/** @type {vscode.StatusBarItem | undefined} */
let statusBarItem;

/** @type {{ cached: vscode.TextEditorDecorationType, stale: vscode.TextEditorDecorationType, fresh: vscode.TextEditorDecorationType } | undefined} */
let planDecos;

/** @type {string | null} */
let cachedWhichFg = null;

/** @type {ReturnType<typeof createLspClient> | null} */
let lspClient = null;

/** @type {ReturnType<typeof registerSidebar> | null} */
let sidebarHandle = null;

/** @type {vscode.OutputChannel | undefined} */
let outputChannel;

// ---------------------------------------------------------------------------
// File, Absolute Binary Resolution & Location Config Helpers
// ---------------------------------------------------------------------------

function readTextCached(filePath) {
  try {
    const stat = fs.statSync(filePath);
    const cached = fileCache.get(filePath);
    if (cached && cached.mtimeMs === stat.mtimeMs) {
      return cached.text;
    }
    const text = fs.readFileSync(filePath, "utf8");
    fileCache.set(filePath, { mtimeMs: stat.mtimeMs, text });
    return text;
  } catch {
    return null;
  }
}

function isExecutableFile(p) {
  try {
    const st = fs.statSync(p);
    if (!st.isFile()) return false;
    fs.accessSync(p, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Permanently avoids the bash `fg` job-control builtin by resolving an
 * absolute filesystem path to the Fieldgraph `fg` binary.
 */
function resolveFgBinary(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const configured = (cfg.get("fgPath") || "fg").trim();

  if (configured && configured !== "fg") {
    if (path.isAbsolute(configured)) {
      return configured;
    }
    const folder = docUri ? vscode.workspace.getWorkspaceFolder(docUri) : undefined;
    if (folder) {
      const candidate = path.join(folder.uri.fsPath, configured);
      if (isExecutableFile(candidate)) return candidate;
    }
    return configured;
  }

  // 1. Walk up from docUri and workspace folders for target/{release,debug}/fg
  const folders = [];
  if (docUri && docUri.fsPath) {
    let dir = path.dirname(docUri.fsPath);
    for (let i = 0; i < 6; i++) {
      if (!folders.includes(dir)) folders.push(dir);
      const parent = path.dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
    const wf = vscode.workspace.getWorkspaceFolder(docUri);
    if (wf && !folders.includes(wf.uri.fsPath)) folders.push(wf.uri.fsPath);
  }
  for (const wf of vscode.workspace.workspaceFolders || []) {
    if (!folders.includes(wf.uri.fsPath)) folders.push(wf.uri.fsPath);
  }
  for (const root of folders) {
    for (const rel of ["target/release/fg", "target/debug/fg"]) {
      const candidate = path.join(root, rel);
      if (isExecutableFile(candidate)) return candidate;
    }
  }

  // 2. Standard install locations
  const stdCandidates = [
    path.join(os.homedir(), ".local", "bin", "fg"),
    path.join(os.homedir(), ".cargo", "bin", "fg"),
    "/usr/local/bin/fg",
    "/usr/bin/fg",
  ];
  for (const c of stdCandidates) {
    if (isExecutableFile(c)) return c;
  }

  // 3. `which -a fg`, ignoring shell builtins (must start with `/`)
  if (cachedWhichFg && isExecutableFile(cachedWhichFg)) {
    return cachedWhichFg;
  }
  try {
    const out = cp.execFileSync("which", ["-a", "fg"], {
      encoding: "utf8",
      timeout: 2000,
      stdio: ["ignore", "pipe", "ignore"],
    });
    for (const line of out.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (trimmed.startsWith("/") && isExecutableFile(trimmed)) {
        cachedWhichFg = trimmed;
        return trimmed;
      }
    }
  } catch {
    // ignore
  }

  return "fg";
}

function resolveLocationArgs(docUri, parsedProject, includeFileFallback) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const cfgProject = (cfg.get("project") || "").trim();
  const cfgStore = (cfg.get("store") || "").trim();
  const cfgCluster = (cfg.get("cluster") || "").trim();

  const project = cfgProject || (includeFileFallback && parsedProject && parsedProject.name) || "";
  const cluster = cfgCluster || (includeFileFallback && parsedProject && parsedProject.cluster) || "";
  const store = cluster
    ? ""
    : cfgStore || (includeFileFallback && parsedProject && parsedProject.store) || "";

  const args = [];
  if (project) args.push("--project", project);
  if (cluster) {
    args.push("--cluster", cluster);
  } else if (store) {
    args.push("--store", store);
  }
  return { args, hasLocation: Boolean(project || store || cluster), project, store, cluster };
}

function resolveRelativeTlane(baseDir, rawPath) {
  const cleaned = rawPath.replace(/^["']|["']$/g, "");
  const candidates = [
    path.resolve(baseDir, cleaned),
    path.resolve(baseDir, cleaned + ".tlane"),
    path.resolve(baseDir, cleaned + ".lane"),
  ];
  for (const c of candidates) {
    if (fs.existsSync(c) && fs.statSync(c).isFile()) {
      return c;
    }
  }
  return null;
}

// ---------------------------------------------------------------------------
// Offset / Position Helpers
// ---------------------------------------------------------------------------

function buildLineStarts(text) {
  const starts = [0];
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) {
      starts.push(i + 1);
    }
  }
  return starts;
}

function offsetToPosition(lineStarts, offset) {
  const clamped = Math.max(0, offset);
  let lo = 0;
  let hi = lineStarts.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (lineStarts[mid] <= clamped) {
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  const line = Math.max(0, hi);
  const col = clamped - lineStarts[line];
  return new vscode.Position(line, col);
}

function rangeFromOffsets(lineStarts, start, end) {
  return new vscode.Range(
    offsetToPosition(lineStarts, start),
    offsetToPosition(lineStarts, Math.max(start, end))
  );
}

function utf8ByteOffsetToCharOffset(text, byteOffset) {
  if (byteOffset <= 0) return 0;
  const buf = Buffer.from(text, "utf8");
  const clamped = Math.min(byteOffset, buf.length);
  return buf.subarray(0, clamped).toString("utf8").length;
}

// ---------------------------------------------------------------------------
// Lightweight .tlane Parser
// ---------------------------------------------------------------------------

function maskNonCode(text) {
  const chars = text.split("");
  const n = chars.length;
  let i = 0;
  while (i < n) {
    const ch = chars[i];
    const next = i + 1 < n ? chars[i + 1] : "";
    if (ch === "/" && next === "/") {
      chars[i] = " ";
      chars[i + 1] = " ";
      i += 2;
      while (i < n && chars[i] !== "\n") {
        chars[i] = " ";
        i++;
      }
      continue;
    }
    if (ch === "/" && next === "*") {
      chars[i] = " ";
      chars[i + 1] = " ";
      i += 2;
      while (i < n) {
        if (chars[i] === "*" && i + 1 < n && chars[i + 1] === "/") {
          chars[i] = " ";
          chars[i + 1] = " ";
          i += 2;
          break;
        }
        if (chars[i] !== "\n") chars[i] = " ";
        i++;
      }
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      const quote = ch;
      i++;
      while (i < n) {
        if (chars[i] === "\\" && quote !== "`") {
          if (chars[i] !== "\n") chars[i] = " ";
          i++;
          if (i < n && chars[i] !== "\n") chars[i] = " ";
          i++;
          continue;
        }
        if (chars[i] === quote) {
          i++;
          break;
        }
        if (chars[i] !== "\n") chars[i] = " ";
        i++;
      }
      continue;
    }
    i++;
  }
  return chars.join("");
}

function findMatchingBrace(masked, openIdx) {
  let depth = 0;
  for (let i = openIdx; i < masked.length; i++) {
    const c = masked[i];
    if (c === "{") depth++;
    else if (c === "}") {
      depth--;
      if (depth === 0) return i;
    }
  }
  return masked.length - 1;
}

function findMatchingParen(masked, openIdx) {
  let depth = 0;
  for (let i = openIdx; i < masked.length; i++) {
    const c = masked[i];
    if (c === "(") depth++;
    else if (c === ")") {
      depth--;
      if (depth === 0) return i;
    }
  }
  return masked.length - 1;
}

function parseProjectHeader(text, masked) {
  const re = /(?:^|\n)[ \t]*project\s*\(/g;
  const m = re.exec(text);
  if (!m) return null;
  const kwIdx = m.index + (m[0].startsWith("\n") ? 1 : 0);
  if (masked[kwIdx] === " ") return null;
  const openParen = m.index + m[0].length - 1;
  const closeParen = findMatchingParen(masked, openParen);
  const inner = text.slice(openParen + 1, closeParen);

  const info = { name: "", store: "", cluster: "" };
  const nameKw = /\bname\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (nameKw) {
    info.name = nameKw[2];
  } else {
    const posStr = /^\s*(["'])([^"']+)\1/.exec(inner);
    if (posStr) info.name = posStr[2];
  }
  const storeKw = /\bstore\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (storeKw) info.store = storeKw[2];
  const clusterKw = /\bcluster\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (clusterKw) info.cluster = clusterKw[2];
  return info;
}

function parseTableBlock(text, masked, blockStart, blockEnd, lineStarts) {
  const columns = [];
  let hasFrom = false;
  let hasComputedCols = false;
  const innerText = text.slice(blockStart + 1, blockEnd);
  const innerLines = innerText.split("\n");
  let cursor = blockStart + 1;

  for (let idx = 0; idx < innerLines.length; idx++) {
    const rawLine = innerLines[idx];
    const lineStartOffset = cursor;
    cursor += rawLine.length + 1;

    const trimmed = rawLine.trim();
    if (!trimmed || trimmed.startsWith("//") || trimmed.startsWith("/*") || trimmed.startsWith("*")) {
      continue;
    }
    if (trimmed.startsWith("from ") || trimmed.startsWith("from[")) {
      hasFrom = true;
      continue;
    }
    if (trimmed === "}") {
      continue;
    }

    const tupleMatch = /^(\s*)\(([^)]+)\)\s*(\*=|\$=|~=|=)\s*(.*)$/.exec(rawLine);
    if (tupleMatch) {
      hasComputedCols = true;
      const indent = tupleMatch[1].length;
      const namesPart = tupleMatch[2];
      const tier = tupleMatch[3];
      const namesOffset = lineStartOffset + indent + 1;
      const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
      let m;
      while ((m = identRe.exec(namesPart)) !== null) {
        const nameStart = namesOffset + m.index;
        const nameEnd = nameStart + m[1].length;
        columns.push({
          name: m[1],
          kind: "column",
          tier,
          tierLabel: TIER_LABELS[tier] || tier,
          sourceLine: trimmed,
          nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
          fullRange: rangeFromOffsets(lineStarts, lineStartOffset + indent, lineStartOffset + rawLine.length),
        });
      }
      continue;
    }

    const colMatch = /^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*(\*=|\$=|~=|=)\s*(.*)$/.exec(rawLine);
    if (colMatch) {
      hasComputedCols = true;
      const indent = colMatch[1].length;
      const colName = colMatch[2];
      const tier = colMatch[3];
      const nameStart = lineStartOffset + indent;
      const nameEnd = nameStart + colName.length;
      columns.push({
        name: colName,
        kind: "column",
        tier,
        tierLabel: TIER_LABELS[tier] || tier,
        sourceLine: trimmed,
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
        fullRange: rangeFromOffsets(lineStarts, nameStart, lineStartOffset + rawLine.length),
      });
      continue;
    }

    const fieldMatch = /^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([^/]+?)(?:\s*\/\/.*)?$/.exec(rawLine);
    if (fieldMatch) {
      const indent = fieldMatch[1].length;
      const fieldName = fieldMatch[2];
      const typeStr = fieldMatch[3].trim();
      const nameStart = lineStartOffset + indent;
      const nameEnd = nameStart + fieldName.length;
      const colonIdx = rawLine.indexOf(":", indent + fieldName.length);
      const typeStartOffset = lineStartOffset + colonIdx + 1;
      columns.push({
        name: fieldName,
        kind: "field",
        tier: null,
        tierLabel: `schema field (${typeStr})`,
        typeStr,
        typeStartOffset,
        typeRawText: rawLine.slice(colonIdx + 1).replace(/\/\/.*$/, ""),
        sourceLine: trimmed,
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
        fullRange: rangeFromOffsets(lineStarts, nameStart, lineStartOffset + rawLine.length),
      });
    }
  }

  return { columns, hasFrom, hasComputedCols };
}

function parseTlaneDocument(text, filePath) {
  const baseDir = filePath ? path.dirname(filePath) : process.cwd();
  const lineStarts = buildLineStarts(text);
  const masked = maskNonCode(text);

  const project = parseProjectHeader(text, masked);
  const pyImports = new Map();
  const pyImportTokens = [];
  const pySourceRanges = [];
  const modImports = [];
  const lets = new Map();
  const letList = [];
  const fns = [];
  const workers = [];
  const tunes = [];
  const storages = [];
  const runs = [];

  // 1. Parse `from python("...") import ...`
  const pyImportRe = /from\s+python\s*\(\s*(["'])([^"']+)\1\s*\)\s*import\s*/g;
  let m;
  while ((m = pyImportRe.exec(text)) !== null) {
    if (masked[m.index] === " ") continue;
    const sourceRaw = m[2];
    const sourceStart = m.index + m[0].indexOf(m[1] + sourceRaw + m[1]) + 1;
    const sourceEnd = sourceStart + sourceRaw.length;
    const sourceRange = rangeFromOffsets(lineStarts, sourceStart, sourceEnd);
    const resolvedPath = path.resolve(baseDir, sourceRaw);
    pySourceRanges.push({ rawPath: sourceRaw, resolvedPath, range: sourceRange });

    let bodyStart = m.index + m[0].length;
    let bodyEnd;
    if (text[bodyStart] === "(") {
      const closeParen = findMatchingParen(masked, bodyStart);
      bodyStart += 1;
      bodyEnd = closeParen;
    } else {
      const nl = text.indexOf("\n", bodyStart);
      bodyEnd = nl === -1 ? text.length : nl;
    }

    const bodyText = text.slice(bodyStart, bodyEnd);
    const itemRe = /\b([A-Za-z_][A-Za-z0-9_]*)(?:\s+as\s+([A-Za-z_][A-Za-z0-9_]*))?\b/g;
    let im;
    while ((im = itemRe.exec(bodyText)) !== null) {
      const absIdx = bodyStart + im.index;
      if (masked[absIdx] === " ") continue;
      const pyName = im[1];
      const localName = im[2] || pyName;
      pyImportTokens.push({
        start: absIdx,
        length: pyName.length,
        isClassLike: /^[A-Z]/.test(pyName),
      });
      let nameOffset = absIdx;
      if (im[2]) {
        nameOffset = absIdx + im[0].lastIndexOf(im[2]);
        pyImportTokens.push({
          start: nameOffset,
          length: localName.length,
          isClassLike: /^[A-Z]/.test(localName),
        });
      }
      const nameRange = rangeFromOffsets(lineStarts, nameOffset, nameOffset + localName.length);
      pyImports.set(localName, {
        localName,
        pyName,
        sourceRaw,
        resolvedPath,
        nameRange,
        sourceRange,
      });
    }
  }

  // 2. Parse relative module imports
  const modImportRe = /(?:^|\n)[ \t]*(?:import|from)\s+(["']?)(\.\.?\/[^\s"'(;]+)\1/g;
  while ((m = modImportRe.exec(text)) !== null) {
    const pathStart = m.index + m[0].lastIndexOf(m[2]);
    if (masked[pathStart] === " ") continue;
    const rawPath = m[2];
    const resolvedPath = resolveRelativeTlane(baseDir, rawPath);
    modImports.push({
      rawPath,
      resolvedPath,
      range: rangeFromOffsets(lineStarts, pathStart, pathStart + rawPath.length),
    });
  }

  // 3. Parse `let` bindings
  const letRe = /(?:^|\n)([ \t]*)let\s+(?:(\([^)]+\))|([A-Za-z_][A-Za-z0-9_]*))\s*(\*=|\$=|~=|=)\s*/g;
  while ((m = letRe.exec(text)) !== null) {
    const letKwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[letKwStart] === " ") continue;

    const tuplePat = m[2];
    const singleName = m[3];
    const tier = m[4];
    const rhsStart = m.index + m[0].length;
    const lineEndIdx = text.indexOf("\n", letKwStart);
    const firstLineEnd = lineEndIdx === -1 ? text.length : lineEndIdx;
    const sourceLine = text.slice(letKwStart, firstLineEnd).trim();

    let kind = "value";
    let blockEnd = firstLineEnd;
    let columns = [];
    let hasFrom = false;
    let hasComputedCols = false;
    let isStreamSplit = false;

    const rhsSlice = text.slice(rhsStart, Math.min(text.length, rhsStart + 120));
    if (rhsSlice.startsWith("{")) {
      kind = "table";
      blockEnd = findMatchingBrace(masked, rhsStart) + 1;
      const tblInfo = parseTableBlock(text, masked, rhsStart, blockEnd - 1, lineStarts);
      columns = tblInfo.columns;
      hasFrom = tblInfo.hasFrom;
      hasComputedCols = tblInfo.hasComputedCols;
    } else if (/^sql(?:\s*\([^)]*\))?\s*`/.test(rhsSlice)) {
      kind = "view";
      const tickStart = text.indexOf("`", rhsStart);
      if (tickStart !== -1) {
        const tickEnd = text.indexOf("`", tickStart + 1);
        blockEnd = tickEnd === -1 ? text.length : tickEnd + 1;
      }
    } else if (/^actor\b/.test(rhsSlice)) {
      kind = "actor";
      const openBrace = masked.indexOf("{", rhsStart);
      const nextNl = text.indexOf("\n", rhsStart);
      if (openBrace !== -1 && (nextNl === -1 || openBrace < nextNl)) {
        blockEnd = findMatchingBrace(masked, openBrace) + 1;
      }
    } else if (/^loop\b/.test(rhsSlice)) {
      kind = "loop";
      const openBrace = masked.indexOf("{", rhsStart);
      if (openBrace !== -1) {
        blockEnd = findMatchingBrace(masked, openBrace) + 1;
      }
    } else {
      const openParen = masked.indexOf("(", rhsStart);
      if (openParen !== -1 && openParen < firstLineEnd) {
        blockEnd = findMatchingParen(masked, openParen) + 1;
      }
      const fullRhs = text.slice(rhsStart, blockEnd);
      if (/\bstream\s*\(/.test(fullRhs)) {
        isStreamSplit = true;
      }
    }

    const fullRange = rangeFromOffsets(lineStarts, letKwStart, blockEnd);
    const tierLabel = TIER_LABELS[tier] || tier;
    const isEditableRoot = kind === "table" && !hasFrom && !hasComputedCols;

    if (singleName) {
      const nameStart = text.indexOf(singleName, letKwStart + 3);
      const nameRange = rangeFromOffsets(lineStarts, nameStart, nameStart + singleName.length);
      const entry = {
        name: singleName,
        tier,
        tierLabel,
        kind,
        isEditableRoot,
        hasFrom,
        hasComputedCols,
        isStreamSplit,
        sourceLine,
        columns,
        nameRange,
        fullRange,
        filePath,
      };
      lets.set(singleName, entry);
      letList.push(entry);
    } else if (tuplePat) {
      const tupleStart = text.indexOf(tuplePat, letKwStart + 3);
      const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
      let tm;
      while ((tm = identRe.exec(tuplePat)) !== null) {
        const nameStart = tupleStart + tm.index;
        const nameRange = rangeFromOffsets(lineStarts, nameStart, nameStart + tm[1].length);
        const entry = {
          name: tm[1],
          tier,
          tierLabel,
          kind,
          isEditableRoot: false,
          hasFrom: false,
          hasComputedCols: false,
          isStreamSplit,
          sourceLine,
          columns: [],
          nameRange,
          fullRange,
          filePath,
        };
        lets.set(tm[1], entry);
        letList.push(entry);
      }
    }
  }

  const splitUseRe = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)\s*\[/g;
  while ((m = splitUseRe.exec(text)) !== null) {
    if (masked[m.index] === " ") continue;
    const target = lets.get(m[1]);
    if (target) target.isStreamSplit = true;
  }

  // 4. Parse `fn`
  const fnRe = /(?:^|\n)([ \t]*)fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
  while ((m = fnRe.exec(text)) !== null) {
    const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[kwStart] === " ") continue;
    const name = m[2];
    const nameStart = text.indexOf(name, kwStart + 2);
    const openBrace = masked.indexOf("{", nameStart);
    const endIdx = openBrace !== -1 ? findMatchingBrace(masked, openBrace) + 1 : text.indexOf("\n", kwStart);
    const finalEnd = endIdx === -1 ? text.length : endIdx;
    const firstNl = text.indexOf("\n", kwStart);
    fns.push({
      name,
      sourceLine: text.slice(kwStart, firstNl === -1 ? text.length : firstNl).trim(),
      nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length),
      fullRange: rangeFromOffsets(lineStarts, kwStart, finalEnd),
      filePath,
    });
  }

  // 5. Parse `worker`, `tune`, `storage`, `run`
  const directiveSpecs = [
    { kw: "worker", list: workers },
    { kw: "tune", list: tunes },
    { kw: "storage", list: storages },
    { kw: "run", list: runs },
  ];
  for (const spec of directiveSpecs) {
    const re = new RegExp(`(?:^|\\n)([ \\t]*)${spec.kw}\\s+([A-Za-z_][A-Za-z0-9_.]*)\\s*\\(`, "g");
    while ((m = re.exec(text)) !== null) {
      const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
      if (masked[kwStart] === " ") continue;
      const name = m[2];
      const nameStart = text.indexOf(name, kwStart + spec.kw.length);
      const openParen = m.index + m[0].length - 1;
      const closeParen = findMatchingParen(masked, openParen);
      const firstNl = text.indexOf("\n", kwStart);
      spec.list.push({
        name,
        sourceLine: text.slice(kwStart, firstNl === -1 ? text.length : firstNl).trim(),
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length),
        fullRange: rangeFromOffsets(lineStarts, kwStart, closeParen + 1),
        filePath,
      });
    }
  }

  return {
    filePath,
    lineStarts,
    masked,
    project,
    pyImports,
    pyImportTokens,
    pySourceRanges,
    modImports,
    lets,
    letList,
    fns,
    workers,
    tunes,
    storages,
    runs,
  };
}

function loadImportedModules(parsed) {
  const modules = [];
  for (const mod of parsed.modImports) {
    if (!mod.resolvedPath) continue;
    const text = readTextCached(mod.resolvedPath);
    if (text !== null) {
      modules.push(parseTlaneDocument(text, mod.resolvedPath));
    }
  }
  return modules;
}

// ---------------------------------------------------------------------------
// 2. Semantic Tokens Provider (rich theme-native highlighting)
// ---------------------------------------------------------------------------

function collectSemanticTokens(text, filePath) {
  const parsed = parseTlaneDocument(text, filePath);
  const { lineStarts, masked } = parsed;
  const tokens = [];

  function pushOffset(start, length, typeIdx, modBits = 0) {
    if (length <= 0) return;
    const pos = offsetToPosition(lineStarts, start);
    tokens.push({ line: pos.line, char: pos.character, length, typeIdx, modBits });
  }

  function pushRange(range, typeIdx, modBits = 0) {
    if (range.start.line !== range.end.line) return;
    const length = range.end.character - range.start.character;
    if (length <= 0) return;
    tokens.push({
      line: range.start.line,
      char: range.start.character,
      length,
      typeIdx,
      modBits,
    });
  }

  const pyOpNames = new Set(parsed.pyImports.keys());
  const fnNames = new Set(parsed.fns.map((f) => f.name));
  const modAliases = new Set(parsed.modImports.map((m) => m.alias).filter(Boolean));
  const tableNames = new Set();
  const valueNames = new Set();
  for (const item of parsed.letList) {
    if (item.kind === "table" || item.kind === "view" || item.kind === "actor" || item.kind === "loop") {
      tableNames.add(item.name);
    } else {
      valueNames.add(item.name);
    }
  }

  // A. Imported Python op names inside `from python(...) import (...)`
  for (const t of parsed.pyImportTokens) {
    pushOffset(t.start, t.length, t.isClassLike ? TOK.class : TOK.function, MOD_DECL);
  }

  // B. Declarations: let tables/views/values, columns, schema & computed types, fns, workers, runs
  for (const item of parsed.letList) {
    const isTableLike = tableNames.has(item.name);
    pushRange(item.nameRange, isTableLike ? TOK.class : TOK.variable, isTableLike ? MOD_DECL : MOD_DECL | MOD_READONLY);
    if (item.columns) {
      for (const col of item.columns) {
        pushRange(col.nameRange, TOK.property, MOD_DECL);
        if (col.typeRawText) {
          const typeIdentRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
          let tm;
          while ((tm = typeIdentRe.exec(col.typeRawText)) !== null) {
            pushOffset(col.typeStartOffset + tm.index, tm[1].length, TOK.type, 0);
          }
        }
      }
    }
  }

  for (const f of parsed.fns) pushRange(f.nameRange, TOK.function, MOD_DECL);
  for (const w of parsed.workers) pushRange(w.nameRange, TOK.namespace, MOD_DECL);
  for (const r of parsed.runs) pushRange(r.nameRange, TOK.function, MOD_DECL);

  // C. Storage sigils (`*=`, `$=`, `~=`)
  const sigilRe = /(\*=|\$=|~=)/g;
  let m;
  while ((m = sigilRe.exec(masked)) !== null) {
    pushOffset(m.index, 2, TOK.keyword, 0);
  }

  // D. Named kwargs inside `(...)` or `[...]`: `key =`, `by =`, `max_items =`
  const kwargOffsets = new Set();
  const kwargRe = /[(,\[]\s*([a-z_][a-zA-Z0-9_]*)\s*=(?!=)/g;
  while ((m = kwargRe.exec(masked)) !== null) {
    const nameOffset = m.index + m[0].indexOf(m[1]);
    kwargOffsets.add(nameOffset);
    pushOffset(nameOffset, m[1].length, TOK.parameter, 0);
  }

  // E. Member access `owner.prop` (table -> class, mod -> namespace, value -> readonly var, prop -> property)
  const memberRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = memberRe.exec(masked)) !== null) {
    const owner = m[1];
    const prop = m[2];
    const ownerStart = m.index;
    const propStart = m.index + owner.length + 1;
    if (modAliases.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.namespace, 0);
      pushOffset(propStart, prop.length, TOK.class, 0);
    } else if (tableNames.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.class, 0);
      pushOffset(propStart, prop.length, TOK.property, 0);
    } else if (valueNames.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.variable, MOD_READONLY);
      pushOffset(propStart, prop.length, TOK.property, 0);
    } else {
      pushOffset(propStart, prop.length, TOK.property, 0);
    }
  }

  // F. Identifier usages across code (ops, fns, tables, values, module aliases)
  const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = identRe.exec(masked)) !== null) {
    const name = m[1];
    const start = m.index;
    const prevCh = start > 0 ? masked[start - 1] : "";
    if (prevCh === "." || kwargOffsets.has(start)) continue;

    if (pyOpNames.has(name)) {
      pushOffset(start, name.length, /^[A-Z]/.test(name) ? TOK.class : TOK.function, 0);
    } else if (fnNames.has(name)) {
      pushOffset(start, name.length, TOK.function, 0);
    } else if (tableNames.has(name)) {
      pushOffset(start, name.length, TOK.class, 0);
    } else if (valueNames.has(name)) {
      pushOffset(start, name.length, TOK.variable, MOD_READONLY);
    } else if (modAliases.has(name)) {
      pushOffset(start, name.length, TOK.namespace, 0);
    }
  }

  // G. Interpolated refs inside `` sql`... ${table} / ${mod.table} / ${table@"tag"} ...` ``
  const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?/g;
  while ((m = sqlInterpRe.exec(text)) !== null) {
    const first = m[1];
    const second = m[2];
    const firstStart = m.index + m[0].indexOf(first);
    if (second) {
      pushOffset(firstStart, first.length, modAliases.has(first) ? TOK.namespace : TOK.class, 0);
      pushOffset(firstStart + first.length + 1, second.length, TOK.class, 0);
    } else if (tableNames.has(first)) {
      pushOffset(firstStart, first.length, TOK.class, 0);
    } else if (valueNames.has(first)) {
      pushOffset(firstStart, first.length, TOK.variable, MOD_READONLY);
    }
  }

  // Sort by (line, char) and drop overlapping duplicates (declarations win)
  tokens.sort((a, b) => a.line - b.line || a.char - b.char || b.modBits - a.modBits);
  const deduped = [];
  let lastLine = -1;
  let lastEnd = -1;
  for (const tok of tokens) {
    if (tok.line === lastLine && tok.char < lastEnd) {
      continue;
    }
    deduped.push(tok);
    lastLine = tok.line;
    lastEnd = tok.char + tok.length;
  }

  return deduped;
}

class TlaneSemanticTokensProvider {
  async provideDocumentSemanticTokens(doc) {
    if (lspClient && lspClient.isReady()) {
      const res = await lspClient.request("semanticTokens/full", {
        textDocument: { uri: doc.uri.toString() },
      });
      if (res && Array.isArray(res.data) && res.data.length > 0) {
        return new vscode.SemanticTokens(new Uint32Array(res.data), res.resultId);
      }
    }
    const builder = new vscode.SemanticTokensBuilder(SEMANTIC_LEGEND);
    const tokens = collectSemanticTokens(doc.getText(), doc.uri.fsPath);
    for (const t of tokens) {
      builder.push(t.line, t.char, t.length, t.typeIdx, t.modBits);
    }
    return builder.build();
  }
}

function lspPosToVs(pos) {
  return new vscode.Position(
    Math.max(0, Number(pos && pos.line) || 0),
    Math.max(0, Number(pos && pos.character) || 0)
  );
}

function lspRangeToVs(range) {
  if (!range || !range.start || !range.end) {
    return new vscode.Range(0, 0, 0, 0);
  }
  return new vscode.Range(lspPosToVs(range.start), lspPosToVs(range.end));
}

function vsRangeToLsp(range) {
  return {
    start: { line: range.start.line, character: range.start.character },
    end: { line: range.end.line, character: range.end.character },
  };
}

function lspWorkspaceEditToVs(rawEdit) {
  if (!rawEdit || typeof rawEdit !== "object") return undefined;
  const edit = new vscode.WorkspaceEdit();
  let hasEdits = false;
  if (rawEdit.changes && typeof rawEdit.changes === "object") {
    for (const [uriStr, edits] of Object.entries(rawEdit.changes)) {
      if (!Array.isArray(edits)) continue;
      const uri = vscode.Uri.parse(uriStr);
      for (const e of edits) {
        if (!e || !e.range) continue;
        edit.replace(uri, lspRangeToVs(e.range), String(e.newText ?? ""));
        hasEdits = true;
      }
    }
  }
  if (Array.isArray(rawEdit.documentChanges)) {
    for (const change of rawEdit.documentChanges) {
      if (change && change.textDocument && change.textDocument.uri && Array.isArray(change.edits)) {
        const uri = vscode.Uri.parse(change.textDocument.uri);
        for (const e of change.edits) {
          if (!e || !e.range) continue;
          edit.replace(uri, lspRangeToVs(e.range), String(e.newText ?? ""));
          hasEdits = true;
        }
      }
    }
  }
  return hasEdits ? edit : undefined;
}

class TlaneInlayHintsProvider {
  async provideInlayHints(doc, range) {
    const cfg = vscode.workspace.getConfiguration("tlane", doc.uri);
    if (!cfg.get("inlayHints", true)) return [];
    if (!lspClient || !lspClient.isReady()) return [];

    const res = await lspClient.request("inlayHint", {
      textDocument: { uri: doc.uri.toString() },
      range: vsRangeToLsp(range),
    });
    if (!Array.isArray(res)) return [];

    const hints = [];
    for (const h of res) {
      if (!h || !h.position || h.label === undefined) continue;
      const label = Array.isArray(h.label)
        ? h.label.map((p) => (typeof p === "string" ? p : p && p.value ? String(p.value) : "")).join("")
        : String(h.label);
      const kind =
        h.kind === 1
          ? vscode.InlayHintKind.Type
          : h.kind === 2
            ? vscode.InlayHintKind.Parameter
            : undefined;
      const hint = new vscode.InlayHint(lspPosToVs(h.position), label, kind);
      if (h.paddingLeft) hint.paddingLeft = true;
      if (h.paddingRight) hint.paddingRight = true;
      if (h.tooltip) {
        hint.tooltip =
          typeof h.tooltip === "string"
            ? h.tooltip
            : new vscode.MarkdownString(String(h.tooltip.value || ""));
      }
      hints.push(hint);
    }
    return hints;
  }
}

class TlaneCodeActionProvider {
  async provideCodeActions(doc, range, ctx) {
    if (!lspClient || !lspClient.isReady()) return [];

    const diagnostics = (ctx && Array.isArray(ctx.diagnostics) ? ctx.diagnostics : []).map((d) => ({
      range: vsRangeToLsp(d.range),
      severity:
        d.severity === vscode.DiagnosticSeverity.Error
          ? 1
          : d.severity === vscode.DiagnosticSeverity.Warning
            ? 2
            : d.severity === vscode.DiagnosticSeverity.Information
              ? 3
              : 4,
      code: d.code,
      source: d.source,
      message: d.message,
    }));

    const res = await lspClient.request("codeAction", {
      textDocument: { uri: doc.uri.toString() },
      range: vsRangeToLsp(range),
      context: { diagnostics },
    });
    if (!Array.isArray(res)) return [];

    const actions = [];
    for (const item of res) {
      if (!item || typeof item.title !== "string") continue;
      const kind =
        typeof item.kind === "string" ? new vscode.CodeActionKind(item.kind) : vscode.CodeActionKind.QuickFix;
      const action = new vscode.CodeAction(item.title, kind);
      if (item.isPreferred) action.isPreferred = true;
      if (item.edit) {
        action.edit = lspWorkspaceEditToVs(item.edit);
      }
      if (item.command && typeof item.command === "string") {
        action.command = {
          command: item.command,
          title: item.title,
          arguments: Array.isArray(item.arguments) ? item.arguments : undefined,
        };
      } else if (item.command && typeof item.command === "object" && item.command.command) {
        action.command = {
          command: item.command.command,
          title: item.command.title || item.title,
          arguments: Array.isArray(item.command.arguments) ? item.command.arguments : undefined,
        };
      }
      actions.push(action);
    }
    return actions;
  }
}

class TlaneDocumentFormattingEditProvider {
  async provideDocumentFormattingEdits(doc, options) {
    if (!lspClient || !lspClient.isReady()) return [];

    const res = await lspClient.request("formatting", {
      textDocument: { uri: doc.uri.toString() },
      options: {
        tabSize: (options && options.tabSize) || 2,
        insertSpaces: options ? Boolean(options.insertSpaces) : true,
      },
    });
    if (!Array.isArray(res)) return [];

    return res
      .filter((e) => e && e.range)
      .map((e) => vscode.TextEdit.replace(lspRangeToVs(e.range), String(e.newText ?? "")));
  }
}

// ---------------------------------------------------------------------------
// Python Symbol Inspector (zero-dependency)
// ---------------------------------------------------------------------------

function inspectPythonSymbol(pyFilePath, symbolName) {
  const text = readTextCached(pyFilePath);
  if (text === null) return null;

  const lines = text.split(/\r?\n/);
  const escaped = symbolName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const defRe = new RegExp(`^([ \\t]*)(async\\s+def|def|class)\\s+(${escaped})\\b`);

  let matchLine = -1;
  let indentLen = 0;
  let kindKw = "";
  let nameCol = 0;

  for (let i = 0; i < lines.length; i++) {
    const m = defRe.exec(lines[i]);
    if (m) {
      if (m[1].length === 0) {
        matchLine = i;
        indentLen = 0;
        kindKw = m[2];
        nameCol = lines[i].indexOf(symbolName, m[1].length + m[2].length);
        break;
      }
      if (matchLine === -1) {
        matchLine = i;
        indentLen = m[1].length;
        kindKw = m[2];
        nameCol = lines[i].indexOf(symbolName, m[1].length + m[2].length);
      }
    }
  }

  if (matchLine === -1) return null;

  const sigLines = [];
  let parenDepth = 0;
  let sigEndLine = matchLine;
  for (let i = matchLine; i < Math.min(lines.length, matchLine + 30); i++) {
    const line = lines[i];
    sigLines.push(line);
    sigEndLine = i;
    let inStr = null;
    for (let c = 0; c < line.length; c++) {
      const ch = line[c];
      if (inStr) {
        if (ch === "\\" && c + 1 < line.length) {
          c++;
          continue;
        }
        if (ch === inStr) inStr = null;
        continue;
      }
      if (ch === "#") break;
      if (ch === '"' || ch === "'") {
        inStr = ch;
        continue;
      }
      if (ch === "(" || ch === "[" || ch === "{") parenDepth++;
      else if (ch === ")" || ch === "]" || ch === "}") parenDepth = Math.max(0, parenDepth - 1);
    }
    const withoutComment = line.replace(/#.*$/, "").trimEnd();
    if (parenDepth === 0 && withoutComment.endsWith(":")) {
      break;
    }
  }

  const signature = sigLines.join("\n").trim();
  let docstring = "";
  let hasYield = false;
  let docChecked = false;

  for (let i = sigEndLine + 1; i < lines.length; i++) {
    const line = lines[i];
    const trimmed = line.trim();
    if (!trimmed) continue;

    const curIndent = line.length - line.trimStart().length;
    if (curIndent <= indentLen) break;

    if (!docChecked) {
      docChecked = true;
      const docStart = /^(?:[rRuUfFbB]{0,2})("""|''')/.exec(trimmed);
      if (docStart) {
        const quote = docStart[1];
        const afterOpen = trimmed.slice(docStart[0].length);
        const closeInSame = afterOpen.indexOf(quote);
        if (closeInSame !== -1) {
          docstring = afterOpen.slice(0, closeInSame).trim();
        } else {
          const docParts = [afterOpen];
          for (let j = i + 1; j < lines.length; j++) {
            const dl = lines[j];
            const closeIdx = dl.indexOf(quote);
            if (closeIdx !== -1) {
              docParts.push(dl.slice(0, closeIdx));
              i = j;
              break;
            }
            docParts.push(dl);
          }
          docstring = docParts
            .map((l) => l.trim())
            .join("\n")
            .trim();
        }
        continue;
      }
    }

    if (!trimmed.startsWith("#")) {
      const codePart = trimmed.replace(/#.*$/, "");
      if (/\byield\b/.test(codePart)) hasYield = true;
    }
  }

  let shape;
  if (kindKw === "class") {
    shape = "stateful class";
  } else if (kindKw.startsWith("async")) {
    shape = hasYield ? "async def / 1->N generator (yield)" : "async def";
  } else if (hasYield) {
    shape = "1->N generator (yield)";
  } else {
    shape = "1->1 function";
  }

  return {
    line: matchLine,
    col: Math.max(0, nameCol),
    signature,
    docstring,
    shape,
  };
}

// ---------------------------------------------------------------------------
// Live Diagnostics (`fg check`)
// ---------------------------------------------------------------------------

function severityFromWord(word) {
  const w = (word || "").toLowerCase();
  if (w === "warning" || w === "warn") return vscode.DiagnosticSeverity.Warning;
  if (w === "info" || w === "note" || w === "hint") return vscode.DiagnosticSeverity.Information;
  return vscode.DiagnosticSeverity.Error;
}

function parseFgCheckDiagnostics(output, doc, checkFilePath) {
  const diagnostics = [];
  const text = doc.getText();
  const lines = output.split(/\r?\n/);
  const docBase = path.basename(doc.uri.fsPath);
  const checkBase = checkFilePath ? path.basename(checkFilePath) : docBase;

  function makeLineColRange(line1, col1) {
    const clampedLine = Math.min(Math.max(0, line1 - 1), Math.max(0, doc.lineCount - 1));
    const lineLen = doc.lineAt(clampedLine).text.length;
    const startCol = Math.min(Math.max(0, col1 - 1), lineLen);
    const endCol = Math.min(lineLen, Math.max(startCol + 1, lineLen));
    return new vscode.Range(clampedLine, startCol, clampedLine, endCol);
  }

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;

    // Format A: `parse error at line:col: msg` or `lex error at line:col: msg`
    const atMatch = /(?:^|:\s*)(parse|lex)\s+error\s+at\s+(\d+):(\d+):\s*(.+)$/i.exec(line);
    if (atMatch) {
      const kind = atMatch[1].toLowerCase();
      const lineNum = parseInt(atMatch[2], 10);
      const colNum = parseInt(atMatch[3], 10);
      const msg = `${kind} error: ${atMatch[4].trim()}`;
      const diag = new vscode.Diagnostic(
        makeLineColRange(lineNum, colNum),
        msg,
        vscode.DiagnosticSeverity.Error
      );
      diag.source = "fg check";
      diagnostics.push(diag);
      continue;
    }

    // Format B: byte-span checker diagnostics `start..end: [severity:] msg`
    const spanMatch = /^(?:.*?\b)?(\d+)\.\.(\d+):\s*(?:(error|warning|info|note)(?:\[([^\]]+)\])?:\s*)?(.+)$/i.exec(line);
    if (spanMatch) {
      const startByte = parseInt(spanMatch[1], 10);
      const endByte = parseInt(spanMatch[2], 10);
      const sev = severityFromWord(spanMatch[3]);
      const code = spanMatch[4];
      const msg = spanMatch[5].trim();

      const startChar = utf8ByteOffsetToCharOffset(text, startByte);
      let endChar = utf8ByteOffsetToCharOffset(text, endByte);
      if (endChar <= startChar && startChar < text.length) {
        endChar = startChar + 1;
      }
      const range = new vscode.Range(doc.positionAt(startChar), doc.positionAt(endChar));
      const diag = new vscode.Diagnostic(range, msg, sev);
      diag.source = "fg check";
      if (code) diag.code = code;
      diagnostics.push(diag);
      continue;
    }

    // Format C: `[file:]line:col: [severity[code]:] msg`
    const lcMatch = /^(?:(.+?):)?(\d+):(\d+):\s*(?:(error|warning|info|note)(?:\[([^\]]+)\])?:\s*)?(.+)$/i.exec(line);
    if (lcMatch) {
      const diagFile = lcMatch[1];
      if (diagFile) {
        const base = path.basename(diagFile.trim());
        if (
          base !== docBase &&
          base !== checkBase &&
          (diagFile.includes("/") || diagFile.includes("\\") || diagFile.endsWith(".tlane") || diagFile.endsWith(".lane"))
        ) {
          continue;
        }
      }
      const lineNum = parseInt(lcMatch[2], 10);
      const colNum = parseInt(lcMatch[3], 10);
      const sev = severityFromWord(lcMatch[4]);
      const code = lcMatch[5];
      const msg = lcMatch[6].trim();

      const diag = new vscode.Diagnostic(makeLineColRange(lineNum, colNum), msg, sev);
      diag.source = "fg check";
      if (code) diag.code = code;
      diagnostics.push(diag);
    }
  }

  return diagnostics;
}

function getLintTempPath(filePath) {
  return path.join(path.dirname(filePath), `.${path.basename(filePath)}.tlane-lint.tmp`);
}

function removeFileQuietly(p) {
  if (!p) return;
  try {
    fs.unlinkSync(p);
  } catch {
    // ignore
  }
}

function runFgCheck(doc, diagnosticCollection, useTempBuffer) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    return;
  }

  const filePath = doc.uri.fsPath;
  const seq = (lintSeq.get(filePath) || 0) + 1;
  lintSeq.set(filePath, seq);

  const fgBin = resolveFgBinary(doc.uri);
  const cfg = vscode.workspace.getConfiguration("tlane", doc.uri);
  const strict = Boolean(cfg.get("strictCheck", true));

  const useTemp = Boolean(useTempBuffer || doc.isDirty);
  let targetFile = filePath;
  let tmpFile = null;

  if (useTemp) {
    tmpFile = getLintTempPath(filePath);
    try {
      fs.writeFileSync(tmpFile, doc.getText(), "utf8");
      targetFile = tmpFile;
    } catch {
      tmpFile = null;
      targetFile = filePath;
    }
  }

  const args = ["check", targetFile];
  if (strict) args.push("--strict");
  const cwd = path.dirname(filePath);

  let launched = false;
  try {
    cp.execFile(fgBin, args, { cwd, timeout: 15000 }, (err, stdout, stderr) => {
      try {
        if (lintSeq.get(filePath) !== seq) {
          return;
        }

        const combined = [stderr, stdout].filter(Boolean).join("\n");
        if (!err) {
          diagnosticCollection.set(doc.uri, []);
          return;
        }

        if (err.code === "ENOENT") {
          diagnosticCollection.delete(doc.uri);
          return;
        }

        const parsed = parseFgCheckDiagnostics(combined, doc, targetFile);
        if (parsed.length > 0) {
          diagnosticCollection.set(doc.uri, parsed);
        } else {
          const fallbackMsg = (combined || err.message || "fg check failed").trim().split("\n")[0];
          const firstLineLen = doc.lineCount > 0 ? doc.lineAt(0).text.length : 0;
          const diag = new vscode.Diagnostic(
            new vscode.Range(0, 0, 0, firstLineLen),
            fallbackMsg,
            vscode.DiagnosticSeverity.Error
          );
          diag.source = "fg check";
          diagnosticCollection.set(doc.uri, [diag]);
        }
      } finally {
        removeFileQuietly(tmpFile);
      }
    });
    launched = true;
  } finally {
    if (!launched) {
      removeFileQuietly(tmpFile);
    }
  }
}

function scheduleLiveLint(doc, diagnosticCollection) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    return;
  }
  const key = doc.uri.fsPath;
  const existing = lintTimers.get(key);
  if (existing) clearTimeout(existing);
  const handle = setTimeout(() => {
    lintTimers.delete(key);
    runFgCheck(doc, diagnosticCollection, true);
  }, LINT_DEBOUNCE_MS);
  lintTimers.set(key, handle);
}

function cancelLiveLint(filePath) {
  const existing = lintTimers.get(filePath);
  if (existing) {
    clearTimeout(existing);
    lintTimers.delete(filePath);
  }
}

// ---------------------------------------------------------------------------
// Live `fg plan` Sync Overlay (background only, ghost badges + Plan Diff Webview)
// ---------------------------------------------------------------------------

function createPlanDecorations() {
  return {
    cached: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#73c991",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
    stale: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#e5a04b",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
    fresh: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#569cd6",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
  };
}

function formatPlanStatusBadge(status) {
  switch (status) {
    case "Cached":
      return { bucket: "cached", text: "✓ cached" };
    case "StaleOp":
      return { bucket: "stale", text: "⟳ stale (op changed)" };
    case "StaleRecipe":
      return { bucket: "stale", text: "⟳ stale (recipe changed)" };
    case "New":
      return { bucket: "fresh", text: "✦ new" };
    default:
      return null;
  }
}

function summarizeTablePlan(filePath, tableName) {
  const state = planCache.get(filePath);
  if (!state || !state.report || !Array.isArray(state.report.entries)) {
    return null;
  }
  let cached = 0;
  let stale = 0;
  let fresh = 0;
  const prefix = tableName + ".";
  for (const entry of state.report.entries) {
    if (entry.node === tableName || entry.node.startsWith(prefix)) {
      if (entry.status === "Cached") cached++;
      else if (entry.status === "StaleOp" || entry.status === "StaleRecipe") stale++;
      else if (entry.status === "New") fresh++;
    }
  }
  const total = cached + stale + fresh;
  if (total === 0) return null;

  const parts = [];
  if (stale > 0) parts.push(`⟳ ${stale} stale`);
  if (fresh > 0) parts.push(`✦ ${fresh} new`);
  if (cached > 0) parts.push(`✓ ${cached} cached`);
  return { cached, stale, fresh, total, label: parts.join(" · ") };
}

function applyPlanDecorationsToEditor(editor) {
  if (!editor || !planDecos || editor.document.languageId !== LANGUAGE_ID) {
    return;
  }
  const filePath = editor.document.uri.fsPath;
  const state = planCache.get(filePath);
  if (!state || !state.byNode || state.byNode.size === 0) {
    editor.setDecorations(planDecos.cached, []);
    editor.setDecorations(planDecos.stale, []);
    editor.setDecorations(planDecos.fresh, []);
    return;
  }

  const parsed = parseTlaneDocument(editor.document.getText(), filePath);
  const buckets = { cached: [], stale: [], fresh: [] };
  const decoratedLines = new Set();

  function addBadgeAtLine(lineNum, entry) {
    if (lineNum < 0 || lineNum >= editor.document.lineCount || decoratedLines.has(lineNum)) {
      return;
    }
    const badge = formatPlanStatusBadge(entry.status);
    if (!badge) return;
    decoratedLines.add(lineNum);
    const lineEnd = editor.document.lineAt(lineNum).range.end;
    buckets[badge.bucket].push({
      range: new vscode.Range(lineEnd, lineEnd),
      renderOptions: {
        after: {
          contentText: badge.text,
        },
      },
    });
  }

  for (const item of parsed.letList) {
    const tblEntry = state.byNode.get(item.name);
    if (tblEntry) {
      addBadgeAtLine(item.nameRange.start.line, tblEntry);
    }
    if (item.columns) {
      for (const col of item.columns) {
        const colEntry = state.byNode.get(`${item.name}.${col.name}`);
        if (colEntry) {
          addBadgeAtLine(col.nameRange.start.line, colEntry);
        }
      }
    }
  }

  editor.setDecorations(planDecos.cached, buckets.cached);
  editor.setDecorations(planDecos.stale, buckets.stale);
  editor.setDecorations(planDecos.fresh, buckets.fresh);
}

function updateStatusBarForActiveEditor() {
  if (!statusBarItem) return;
  const editor = vscode.window.activeTextEditor;
  if (!editor || editor.document.languageId !== LANGUAGE_ID || editor.document.uri.scheme !== "file") {
    statusBarItem.hide();
    return;
  }

  const filePath = editor.document.uri.fsPath;
  const state = planCache.get(filePath);
  if (!state) {
    statusBarItem.text = "$(sync) Fieldgraph: plan";
    statusBarItem.tooltip = "Click to inspect plan diff";
    statusBarItem.show();
    return;
  }
  if (state.noStore) {
    statusBarItem.text = "$(database) Fieldgraph: no store";
    statusBarItem.tooltip = "Configure tlane.store / tlane.project or add project(...) in the .tlane file. Click to view details.";
    statusBarItem.show();
    return;
  }
  if (state.report) {
    const r = state.report;
    const cached = r.cached || 0;
    const stale = r.stale || 0;
    const fresh = r.new_nodes || 0;
    statusBarItem.text = `$(pulse) Fieldgraph: ${cached} cached · ${stale} stale · ${fresh} new`;
    statusBarItem.tooltip = "Click to open Plan Diff";
    statusBarItem.show();
    return;
  }
  statusBarItem.text = "$(warning) Fieldgraph: plan unavailable";
  statusBarItem.tooltip = state.error || "Click to inspect plan status";
  statusBarItem.show();
}

function parsePlanJson(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return null;
  const parsed = JSON.parse(trimmed);
  if (!parsed || !Array.isArray(parsed.entries)) return null;
  const byNode = new Map();
  for (const entry of parsed.entries) {
    if (entry && typeof entry.node === "string") {
      byNode.set(entry.node, entry);
    }
  }
  return { report: parsed, byNode };
}

function runFgPlan(doc, onDone) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    if (onDone) onDone(null);
    return;
  }

  const filePath = doc.uri.fsPath;
  const parsed = parseTlaneDocument(doc.getText(), filePath);
  const loc = resolveLocationArgs(doc.uri, parsed.project, false);

  const fgBin = resolveFgBinary(doc.uri);
  const args = ["plan", filePath, "--json", ...loc.args];
  const cwd = path.dirname(filePath);

  if (statusBarItem && vscode.window.activeTextEditor && vscode.window.activeTextEditor.document === doc) {
    statusBarItem.text = "$(sync~spin) Fieldgraph: planning…";
    statusBarItem.show();
  }

  cp.execFile(fgBin, args, { cwd, timeout: 20000 }, (err, stdout, stderr) => {
    let state;
    if (!err) {
      try {
        const result = parsePlanJson(stdout);
        state = result
          ? { report: result.report, byNode: result.byNode, noStore: false, error: null }
          : { report: null, byNode: new Map(), noStore: false, error: "Empty plan output" };
      } catch (parseErr) {
        state = { report: null, byNode: new Map(), noStore: false, error: String(parseErr) };
      }
    } else {
      const msg = (stderr || stdout || err.message || "").trim();
      const missingStore =
        err.code === "ENOENT" ||
        (!loc.hasLocation && !parsed.project) ||
        /no store|project|not found|connect|store/i.test(msg);
      state = {
        report: null,
        byNode: new Map(),
        noStore: missingStore,
        error: msg.split("\n")[0] || "fg plan failed",
      };
    }

    planCache.set(filePath, state);

    for (const editor of vscode.window.visibleTextEditors) {
      if (editor.document.uri.fsPath === filePath) {
        applyPlanDecorationsToEditor(editor);
      }
    }
    updateStatusBarForActiveEditor();
    codeLensEmitter.fire();

    if (sidebarHandle && typeof sidebarHandle.refreshTables === "function") {
      sidebarHandle.refreshTables();
    }

    const diffPanel = planDiffPanels.get(filePath);
    if (diffPanel) {
      diffPanel.webview.html = buildPlanDiffWebviewHtml(filePath, state);
    }

    if (onDone) onDone(state);
  });
}

function refreshPlansForOpenTlaneDocs() {
  for (const doc of vscode.workspace.textDocuments) {
    if (doc.languageId === LANGUAGE_ID && doc.uri.scheme === "file") {
      runFgPlan(doc);
    }
  }
}

function buildPlanDiffWebviewHtml(filePath, state) {
  const fileName = escapeHtml(path.basename(filePath));
  const entries = (state && state.report && state.report.entries) || [];
  const cached = (state && state.report && state.report.cached) || 0;
  const stale = (state && state.report && state.report.stale) || 0;
  const fresh = (state && state.report && state.report.new_nodes) || 0;

  let bodyHtml;
  if (!state) {
    bodyHtml = `<div class="empty">Running <code>fg plan</code>…</div>`;
  } else if (state.noStore) {
    bodyHtml = `<div class="empty">No store configured. Set <code>tlane.store</code> / <code>tlane.project</code> in settings or add <code>project(...)</code> in <code>${fileName}</code>.</div>`;
  } else if (state.error) {
    bodyHtml = `<div class="banner">${escapeHtml(state.error)}</div>`;
  } else if (entries.length === 0) {
    bodyHtml = `<div class="empty">No planned nodes in ${fileName}.</div>`;
  } else {
    const rowsHtml = entries
      .map((e) => {
        const b = formatPlanStatusBadge(e.status) || { bucket: "cached", text: e.status };
        const cls = b.bucket === "stale" ? "st-stale" : b.bucket === "fresh" ? "st-new" : "st-cached";
        return `<tr>
          <td class="mono">${escapeHtml(e.node)}</td>
          <td class="mono muted">${escapeHtml(e.op_name || "—")}</td>
          <td class="${cls}">${escapeHtml(b.text)}</td>
        </tr>`;
      })
      .join("");
    bodyHtml = `<div class="grid-wrap"><table>
      <thead><tr><th>Node</th><th>Op</th><th>Status</th></tr></thead>
      <tbody>${rowsHtml}</tbody>
    </table></div>`;
  }

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<style>
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: var(--vscode-font-family, -apple-system, BlinkMacSystemFont, sans-serif);
    font-size: 12px;
    color: var(--vscode-foreground);
    background: var(--vscode-editor-background);
    display: flex;
    flex-direction: column;
    height: 100vh;
  }
  .topbar {
    height: 38px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 10px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
    flex-shrink: 0;
  }
  .title { font-weight: 600; font-family: var(--vscode-editor-font-family, monospace); }
  .meta { opacity: 0.65; font-size: 11px; }
  .spacer { flex: 1; }
  button.icon-btn {
    height: 24px;
    padding: 0 8px;
    border: 1px solid transparent;
    border-radius: 3px;
    background: transparent;
    color: var(--vscode-foreground);
    cursor: pointer;
    font-size: 12px;
    opacity: 0.8;
  }
  button.icon-btn:hover { opacity: 1; background: rgba(128,128,128,0.14); }
  .grid-wrap { flex: 1; overflow: auto; }
  table { width: 100%; border-collapse: collapse; }
  thead th {
    position: sticky; top: 0; height: 28px; padding: 0 12px;
    text-align: left; font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em;
    opacity: 0.7; font-weight: 500;
    background: var(--vscode-editor-background);
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
  }
  tbody td {
    height: 26px; padding: 0 12px;
    border-bottom: 1px solid rgba(128,128,128,0.1);
  }
  tbody tr:hover td { background: rgba(255,255,255,0.04); }
  .mono { font-family: var(--vscode-editor-font-family, monospace); }
  .muted { opacity: 0.65; }
  .st-cached { color: #73c991; }
  .st-stale { color: #e5a04b; }
  .st-new { color: #569cd6; }
  .empty { padding: 24px 16px; opacity: 0.65; }
  .banner { padding: 8px 12px; color: var(--vscode-editorWarning-foreground, #e5a04b); border-bottom: 1px solid rgba(128,128,128,0.15); }
</style>
</head>
<body>
  <div class="topbar">
    <span class="title">Plan · ${fileName}</span>
    <span class="meta">${cached} cached · ${stale} stale · ${fresh} new</span>
    <span class="spacer"></span>
    <button class="icon-btn" id="refreshBtn" title="Refresh fg plan">↻ Refresh</button>
  </div>
  ${bodyHtml}
<script>
  const vscode = acquireVsCodeApi();
  document.getElementById("refreshBtn").addEventListener("click", () => {
    vscode.postMessage({ type: "refresh" });
  });
</script>
</body>
</html>`;
}

function openPlanDiffPanel(payload) {
  const editor = vscode.window.activeTextEditor;
  const filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  if (!filePath) return;

  const doc = vscode.workspace.textDocuments.find((d) => d.uri.fsPath === filePath);
  const existing = planDiffPanels.get(filePath);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    if (doc) runFgPlan(doc);
    return;
  }

  const panel = vscode.window.createWebviewPanel(
    "tlanePlanDiff",
    `Plan: ${path.basename(filePath)}`,
    vscode.ViewColumn.Beside,
    { enableScripts: true }
  );
  planDiffPanels.set(filePath, panel);
  panel.onDidDispose(() => planDiffPanels.delete(filePath));

  panel.webview.html = buildPlanDiffWebviewHtml(filePath, planCache.get(filePath));
  panel.webview.onDidReceiveMessage((msg) => {
    if (msg.type === "refresh" && doc) {
      runFgPlan(doc);
    }
  });

  if (doc) runFgPlan(doc);
}

// ---------------------------------------------------------------------------
// Word & Dotted-Member Detection Helper
// ---------------------------------------------------------------------------

function getIdentifierContext(doc, position) {
  const line = doc.lineAt(position.line).text;
  const col = position.character;

  let start = col;
  while (start > 0 && /[A-Za-z0-9_]/.test(line[start - 1])) start--;
  let end = col;
  while (end < line.length && /[A-Za-z0-9_]/.test(line[end])) end++;

  const word = line.slice(start, end);
  if (!word) return null;

  let owner = null;
  if (start > 0 && line[start - 1] === ".") {
    let oEnd = start - 1;
    let oStart = oEnd;
    while (oStart > 0 && /[A-Za-z0-9_]/.test(line[oStart - 1])) oStart--;
    if (oStart < oEnd) {
      owner = line.slice(oStart, oEnd);
    }
  }

  return {
    word,
    owner,
    range: new vscode.Range(position.line, start, position.line, end),
  };
}

// ---------------------------------------------------------------------------
// Go-to-Definition Provider
// ---------------------------------------------------------------------------

class TlaneDefinitionProvider {
  provideDefinition(doc, position) {
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);

    for (const mod of parsed.modImports) {
      if (mod.range.contains(position) && mod.resolvedPath) {
        return new vscode.Location(vscode.Uri.file(mod.resolvedPath), new vscode.Position(0, 0));
      }
    }

    for (const ps of parsed.pySourceRanges) {
      if (ps.range.contains(position) && fs.existsSync(ps.resolvedPath)) {
        return new vscode.Location(vscode.Uri.file(ps.resolvedPath), new vscode.Position(0, 0));
      }
    }

    const ctx = getIdentifierContext(doc, position);
    if (!ctx) return null;

    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    if (ctx.owner) {
      for (const mod of allModules) {
        const tbl = mod.lets.get(ctx.owner);
        if (tbl && tbl.columns) {
          const colDef = tbl.columns.find((c) => c.name === ctx.word);
          if (colDef) {
            return new vscode.Location(vscode.Uri.file(mod.filePath), colDef.nameRange);
          }
        }
      }
    }

    const pyImp = parsed.pyImports.get(ctx.word);
    if (pyImp && fs.existsSync(pyImp.resolvedPath)) {
      const info = inspectPythonSymbol(pyImp.resolvedPath, pyImp.pyName);
      const pos = info ? new vscode.Position(info.line, info.col) : new vscode.Position(0, 0);
      return new vscode.Location(vscode.Uri.file(pyImp.resolvedPath), pos);
    }

    for (const mod of allModules) {
      const binding = mod.lets.get(ctx.word);
      if (binding) {
        return new vscode.Location(vscode.Uri.file(mod.filePath), binding.nameRange);
      }
    }

    for (const mod of allModules) {
      const fnDef = mod.fns.find((f) => f.name === ctx.word);
      if (fnDef) {
        return new vscode.Location(vscode.Uri.file(mod.filePath), fnDef.nameRange);
      }
    }

    return null;
  }
}

// ---------------------------------------------------------------------------
// 3. Hover Provider (with Inline 5-Row Markdown Table Preview)
// ---------------------------------------------------------------------------

function fetchHoverTablePreview(docUri, filePath, parsedProject, tableName) {
  const key = `${filePath}::${tableName}`;
  const now = Date.now();
  const cached = hoverPreviewCache.get(key);
  if (cached && now - cached.ts < HOVER_PREVIEW_TTL_MS) {
    return Promise.resolve(cached.data);
  }

  const fgBin = resolveFgBinary(docUri);
  const loc = resolveLocationArgs(docUri, parsedProject, true);
  const args = ["sql", `SELECT * FROM ${tableName} LIMIT 5`, ...loc.args];
  const cwd = path.dirname(filePath);

  return new Promise((resolve) => {
    cp.execFile(
      fgBin,
      args,
      {
        cwd,
        timeout: 2500,
        maxBuffer: 2 * 1024 * 1024,
        env: { ...process.env, FG_SQL_FORMAT: "json" },
      },
      (err, stdout) => {
        if (err || !stdout || !stdout.trim()) {
          hoverPreviewCache.set(key, { ts: Date.now(), data: null });
          resolve(null);
          return;
        }
        try {
          const data = parseJsonRowsOutput(stdout);
          const result = data.rows.length > 0 ? data : null;
          hoverPreviewCache.set(key, { ts: Date.now(), data: result });
          resolve(result);
        } catch {
          hoverPreviewCache.set(key, { ts: Date.now(), data: null });
          resolve(null);
        }
      }
    );
  });
}

function formatHoverMarkdownTable(data) {
  if (!data || !data.columns.length || !data.rows.length) return "";
  const maxCols = 6;
  const cols = data.columns.slice(0, maxCols);
  const extraCols = data.columns.length > maxCols;

  function escCell(val) {
    if (val === null || val === undefined) return "*null*";
    let s = typeof val === "object" ? JSON.stringify(val) : String(val);
    if (s.length > 22) s = s.slice(0, 21) + "…";
    return s.replace(/\|/g, "\\|").replace(/\r?\n/g, " ");
  }

  const header = `| ${cols.join(" | ")}${extraCols ? " | …" : ""} |`;
  const sep = `| ${cols.map(() => "---").join(" | ")}${extraCols ? " | ---" : ""} |`;
  const body = data.rows
    .slice(0, 5)
    .map((r) => `| ${cols.map((c) => escCell(r[c])).join(" | ")}${extraCols ? " | …" : ""} |`)
    .join("\n");

  return `${header}\n${sep}\n${body}`;
}

class TlaneHoverProvider {
  async provideHover(doc, position) {
    // Check character-level special syntax (`*=`, `$=`, `~=`, `=`, `@"tag"`) first
    const specialHover = getSpecialSyntaxHover(doc, position);
    if (specialHover) return specialHover;

    const ctx = getIdentifierContext(doc, position);
    if (!ctx) return null;

    // Special syntax: `.return` on stream splits / generator return Value
    if (ctx.owner && ctx.word === "return") {
      return makeDocHover(
        {
          title: "Stream Split `.return`",
          desc: "Accesses the final `return` value emitted by a generator op as a `Value` binding.",
          example: "let summary $= raw_stream.return",
        },
        ctx.range
      );
    }

    // Special syntax: `from[key = ...]`
    if (ctx.word === "key") {
      const lineText = doc.lineAt(position.line).text;
      if (/\bfrom\s*\[[^\]]*\bkey\b/.test(lineText)) {
        return makeDocHover(
          {
            title: "`from[key = ...]`",
            desc: "Sets the row identity key expression for a `from` writer clause (e.g., `key = none` for auto-IDs or a deterministic column key).",
            example: "from[key = docs.id] parse_doc(docs.text)",
          },
          ctx.range
        );
      }
    }

    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    if (ctx.owner) {
      for (const mod of allModules) {
        const tbl = mod.lets.get(ctx.owner);
        if (tbl && tbl.columns) {
          const colDef = tbl.columns.find((c) => c.name === ctx.word);
          if (colDef) {
            const md = new vscode.MarkdownString();
            md.appendMarkdown(`**Column** \`${ctx.owner}.${colDef.name}\` — \`${colDef.tierLabel}\`\n\n`);
            md.appendCodeblock(colDef.sourceLine, "tlane");
            return new vscode.Hover(md, ctx.range);
          }
        }
      }
    }

    const pyImp = parsed.pyImports.get(ctx.word);
    if (pyImp) {
      const info = inspectPythonSymbol(pyImp.resolvedPath, pyImp.pyName);
      const md = new vscode.MarkdownString();
      const aliasNote = pyImp.localName !== pyImp.pyName ? ` *(alias of \`${pyImp.pyName}\`)*` : "";
      if (info) {
        md.appendMarkdown(`**Python op** \`${pyImp.localName}\`${aliasNote} — **${info.shape}**\n\n`);
        md.appendCodeblock(info.signature, "python");
        if (info.docstring) {
          md.appendMarkdown(`\n${info.docstring}\n`);
        }
        md.appendMarkdown(`\n*Source:* \`${pyImp.sourceRaw}:${info.line + 1}\``);
      } else {
        md.appendMarkdown(`**Python import** \`${pyImp.localName}\`${aliasNote}\n\n*Source:* \`${pyImp.sourceRaw}\``);
      }
      return new vscode.Hover(md, ctx.range);
    }

    for (const mod of allModules) {
      const binding = mod.lets.get(ctx.word);
      if (binding) {
        const md = new vscode.MarkdownString();
        md.isTrusted = true;
        md.appendMarkdown(`**${binding.kind}** \`${binding.name}\` — \`${binding.tierLabel}\`\n\n`);
        md.appendCodeblock(binding.sourceLine, "tlane");

        if (binding.kind === "table" || binding.kind === "view") {
          const preview = await fetchHoverTablePreview(
            doc.uri,
            mod.filePath,
            mod.project || parsed.project,
            binding.name
          );
          if (preview) {
            md.appendMarkdown(`\n${formatHoverMarkdownTable(preview)}\n`);
          } else if (binding.columns && binding.columns.length > 0) {
            const previewCols = binding.columns
              .slice(0, 12)
              .map((c) => `\`${c.name}\``)
              .join(", ");
            const more = binding.columns.length > 12 ? `, … (+${binding.columns.length - 12})` : "";
            md.appendMarkdown(`\n**Columns:** ${previewCols}${more}\n`);
          }

          const cmdArg = encodeURIComponent(
            JSON.stringify([
              {
                filePath: mod.filePath,
                target: binding.name,
                columns: (binding.columns || []).map((c) => c.name),
              },
            ])
          );
          md.appendMarkdown(`\n[Open Table Explorer](command:tlane.previewTable?${cmdArg})`);
        }
        return new vscode.Hover(md, ctx.range);
      }
    }

    // Fallback: `.tlane` keywords, built-ins, and types
    if (!ctx.owner && Object.prototype.hasOwnProperty.call(SYNTAX_HOVER_DOCS, ctx.word)) {
      return makeDocHover(SYNTAX_HOVER_DOCS[ctx.word], ctx.range);
    }

    return null;
  }
}

// ---------------------------------------------------------------------------
// Smart CodeLens Provider (no `Plan` terminal button; root tables = `👁 Inspect` only)
// ---------------------------------------------------------------------------

class TlaneCodeLensProvider {
  constructor() {
    this.onDidChangeCodeLenses = codeLensEmitter.event;
  }

  provideCodeLenses(doc) {
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const lenses = [];
    const filePath = doc.uri.fsPath;

    // `run <name>(...)`: `▶ Run <name>` only
    for (const r of parsed.runs) {
      const range = new vscode.Range(r.fullRange.start.line, 0, r.fullRange.start.line, 0);
      lenses.push(
        new vscode.CodeLens(range, {
          title: `▶ Run ${r.name}`,
          command: "tlane.runTarget",
          arguments: [{ filePath, target: r.name }],
        })
      );
    }

    for (const item of parsed.letList) {
      if (item.kind === "table" && (item.tier === "$=" || item.tier === "*=")) {
        const range = new vscode.Range(item.fullRange.start.line, 0, item.fullRange.start.line, 0);
        const colNames = (item.columns || []).map((c) => c.name);

        if (item.isEditableRoot) {
          // Schema-only editable root table (no `from`, no computed columns): ONLY `👁 Inspect`
          lenses.push(
            new vscode.CodeLens(range, {
              title: "👁 Inspect",
              command: "tlane.previewTable",
              arguments: [{ filePath, target: item.name, columns: colNames }],
            })
          );
        } else {
          // Computed table: optional sync summary + `▶ Run` + `👁 Inspect`
          const summary = summarizeTablePlan(filePath, item.name);
          if (summary) {
            lenses.push(
              new vscode.CodeLens(range, {
                title: summary.label,
                command: "tlane.showPlanDiff",
                arguments: [{ filePath }],
              })
            );
          }
          lenses.push(
            new vscode.CodeLens(range, {
              title: "▶ Run",
              command: "tlane.runTarget",
              arguments: [{ filePath, target: item.name }],
            }),
            new vscode.CodeLens(range, {
              title: "👁 Inspect",
              command: "tlane.previewTable",
              arguments: [{ filePath, target: item.name, columns: colNames }],
            })
          );
        }
      } else if (item.kind === "view") {
        const range = new vscode.Range(item.fullRange.start.line, 0, item.fullRange.start.line, 0);
        const summary = summarizeTablePlan(filePath, item.name);
        if (summary) {
          lenses.push(
            new vscode.CodeLens(range, {
              title: summary.label,
              command: "tlane.showPlanDiff",
              arguments: [{ filePath }],
            })
          );
        }
        lenses.push(
          new vscode.CodeLens(range, {
            title: "▶ Run",
            command: "tlane.runTarget",
            arguments: [{ filePath, target: item.name }],
          }),
          new vscode.CodeLens(range, {
            title: "👁 Inspect",
            command: "tlane.previewTable",
            arguments: [{ filePath, target: item.name, columns: [] }],
          })
        );
      }
    }

    return lenses;
  }
}

// ---------------------------------------------------------------------------
// Completion Provider (`table.<col>` + keywords/builtins)
// ---------------------------------------------------------------------------

class TlaneCompletionProvider {
  provideCompletionItems(doc, position) {
    const linePrefix = doc.lineAt(position.line).text.slice(0, position.character);
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    const dotMatch = /([A-Za-z_][A-Za-z0-9_]*)\.[A-Za-z0-9_]*$/.exec(linePrefix);
    if (dotMatch) {
      const ownerName = dotMatch[1];
      const items = [];
      const seen = new Set();

      for (const mod of allModules) {
        const binding = mod.lets.get(ownerName);
        if (!binding) continue;

        if (binding.columns) {
          for (const col of binding.columns) {
            if (seen.has(col.name)) continue;
            seen.add(col.name);
            const item = new vscode.CompletionItem(col.name, vscode.CompletionItemKind.Field);
            item.detail = col.tierLabel;
            item.documentation = new vscode.MarkdownString().appendCodeblock(col.sourceLine, "tlane");
            items.push(item);
          }
        }

        if (binding.isStreamSplit && !seen.has("return")) {
          seen.add("return");
          const retItem = new vscode.CompletionItem("return", vscode.CompletionItemKind.Property);
          retItem.detail = "stream split return value";
          items.push(retItem);
        }
      }

      return items;
    }

    const items = [];
    for (const kw of TLANE_KEYWORDS) {
      items.push(new vscode.CompletionItem(kw, vscode.CompletionItemKind.Keyword));
    }
    for (const bi of TLANE_BUILTINS) {
      items.push(new vscode.CompletionItem(bi, vscode.CompletionItemKind.Function));
    }
    for (const entry of parsed.letList) {
      const item = new vscode.CompletionItem(
        entry.name,
        entry.kind === "table" ? vscode.CompletionItemKind.Struct : vscode.CompletionItemKind.Variable
      );
      item.detail = `${entry.kind} (${entry.tierLabel})`;
      items.push(item);
    }
    for (const fnDef of parsed.fns) {
      const item = new vscode.CompletionItem(fnDef.name, vscode.CompletionItemKind.Function);
      item.detail = "fn";
      items.push(item);
    }
    for (const pyImp of parsed.pyImports.values()) {
      const item = new vscode.CompletionItem(pyImp.localName, vscode.CompletionItemKind.Function);
      item.detail = `python(${pyImp.sourceRaw})`;
      items.push(item);
    }

    return items;
  }
}

// ---------------------------------------------------------------------------
// Document Symbol Provider (Outline / Ctrl+Shift+O)
// ---------------------------------------------------------------------------

class TlaneDocumentSymbolProvider {
  provideDocumentSymbols(doc) {
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const symbols = [];

    for (const entry of parsed.letList) {
      const kind =
        entry.kind === "table"
          ? vscode.SymbolKind.Struct
          : entry.kind === "view"
            ? vscode.SymbolKind.Interface
            : entry.kind === "actor"
              ? vscode.SymbolKind.Class
              : vscode.SymbolKind.Variable;
      const sym = new vscode.DocumentSymbol(
        entry.name,
        `${entry.kind} (${entry.tier})`,
        kind,
        entry.fullRange,
        entry.nameRange
      );
      if (entry.columns && entry.columns.length > 0) {
        sym.children = entry.columns.map(
          (col) =>
            new vscode.DocumentSymbol(
              col.name,
              col.tier || col.typeStr || "",
              col.kind === "field" ? vscode.SymbolKind.Field : vscode.SymbolKind.Property,
              col.fullRange,
              col.nameRange
            )
        );
      }
      symbols.push(sym);
    }

    for (const fnDef of parsed.fns) {
      symbols.push(
        new vscode.DocumentSymbol(fnDef.name, "fn", vscode.SymbolKind.Function, fnDef.fullRange, fnDef.nameRange)
      );
    }
    for (const w of parsed.workers) {
      symbols.push(
        new vscode.DocumentSymbol(w.name, "worker", vscode.SymbolKind.Namespace, w.fullRange, w.nameRange)
      );
    }
    for (const t of parsed.tunes) {
      symbols.push(
        new vscode.DocumentSymbol(t.name, "tune", vscode.SymbolKind.Property, t.fullRange, t.nameRange)
      );
    }
    for (const s of parsed.storages) {
      symbols.push(
        new vscode.DocumentSymbol(s.name, "storage", vscode.SymbolKind.Key, s.fullRange, s.nameRange)
      );
    }
    for (const r of parsed.runs) {
      symbols.push(
        new vscode.DocumentSymbol(r.name, "run", vscode.SymbolKind.Method, r.fullRange, r.nameRange)
      );
    }

    symbols.sort((a, b) => a.range.start.compareTo(b.range.start));
    return symbols;
  }
}

// ---------------------------------------------------------------------------
// 4. Redesigned Table Explorer Webview (minimal DataGrip / Linear aesthetic)
// ---------------------------------------------------------------------------

function expandSqlShorthand(rawQuery, tableName) {
  const q = (rawQuery || "").trim();
  if (!q) return `SELECT * FROM ${tableName} LIMIT 100`;
  if (/^(WHERE|ORDER\s+BY)\b/i.test(q)) {
    const hasLimit = /\bLIMIT\s+\d+\b/i.test(q);
    return `SELECT * FROM ${tableName} ${q}${hasLimit ? "" : " LIMIT 100"}`;
  }
  if (/^LIMIT\s+\d+\b/i.test(q)) {
    return `SELECT * FROM ${tableName} ${q}`;
  }
  return q;
}

function parseJsonRowsOutput(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return { columns: [], rows: [] };

  let rows = null;
  try {
    const parsed = JSON.parse(trimmed);
    if (Array.isArray(parsed)) {
      rows = parsed;
    } else if (parsed && Array.isArray(parsed.rows)) {
      rows = parsed.rows;
    } else if (parsed && typeof parsed === "object") {
      const arrayVal = Object.values(parsed).find((v) => Array.isArray(v));
      rows = arrayVal || [parsed];
    }
  } catch {
    const lines = trimmed.split(/\r?\n/).filter((l) => l.trim().length > 0);
    rows = lines.map((l) => JSON.parse(l));
  }

  if (!rows || rows.length === 0) return { columns: [], rows: [] };

  const colSet = new Set();
  const normalizedRows = rows.map((r) => {
    if (r && typeof r === "object" && !Array.isArray(r)) {
      for (const k of Object.keys(r)) colSet.add(k);
      return r;
    }
    colSet.add("value");
    return { value: r };
  });

  return { columns: Array.from(colSet), rows: normalizedRows };
}

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function buildPreviewWebviewHtml(tableName, initialColumns) {
  const safeTable = escapeHtml(tableName);
  const initialColsJson = JSON.stringify(initialColumns || []);

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>${safeTable}</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: var(--vscode-font-family, -apple-system, BlinkMacSystemFont, sans-serif);
    font-size: 12px;
    color: var(--vscode-foreground);
    background: var(--vscode-editor-background);
    display: flex;
    flex-direction: column;
    height: 100vh;
    overflow: hidden;
  }
  /* Compact 38px top bar */
  .topbar {
    min-height: 38px;
    padding: 4px 10px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
    flex-shrink: 0;
  }
  .tbl-name {
    font-weight: 600;
    font-size: 12px;
    font-family: var(--vscode-editor-font-family, monospace);
    white-space: nowrap;
  }
  .meta {
    font-size: 11px;
    opacity: 0.58;
    white-space: nowrap;
  }
  .sql-input {
    flex: 1;
    height: 26px;
    min-height: 26px;
    max-height: 96px;
    resize: none;
    padding: 4px 8px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    line-height: 18px;
    color: var(--vscode-input-foreground);
    background: var(--vscode-input-background);
    border: 1px solid transparent;
    border-radius: 3px;
    outline: none;
    overflow-y: auto;
  }
  .sql-input:focus {
    border-color: var(--vscode-focusBorder, #007acc);
  }
  .actions {
    display: flex;
    align-items: center;
    gap: 2px;
    flex-shrink: 0;
  }
  button.icon-btn {
    height: 26px;
    min-width: 26px;
    padding: 0 7px;
    border: none;
    border-radius: 3px;
    background: transparent;
    color: var(--vscode-foreground);
    cursor: pointer;
    font-size: 12px;
    opacity: 0.78;
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
  button.icon-btn:hover {
    opacity: 1;
    background: rgba(128, 128, 128, 0.16);
  }
  /* Subtle inline banner */
  .banner {
    display: none;
    padding: 6px 12px;
    font-size: 11.5px;
    font-family: var(--vscode-editor-font-family, monospace);
    color: var(--vscode-editorWarning-foreground, #e5a04b);
    background: rgba(229, 160, 75, 0.08);
    border-bottom: 1px solid rgba(229, 160, 75, 0.2);
    white-space: pre-wrap;
    word-break: break-word;
    flex-shrink: 0;
  }
  /* Clean, border-minimal data table */
  .grid-wrap {
    flex: 1;
    overflow: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
  }
  thead th {
    position: sticky;
    top: 0;
    z-index: 2;
    height: 28px;
    padding: 0 10px;
    text-align: left;
    font-family: var(--vscode-font-family, sans-serif);
    font-size: 11px;
    font-weight: 500;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--vscode-foreground);
    opacity: 0.72;
    background: var(--vscode-editor-background);
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.22));
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  thead th:hover { opacity: 1; }
  thead th.num-col { text-align: right; }
  tbody td {
    height: 26px;
    padding: 0 10px;
    border-bottom: 1px solid rgba(128, 128, 128, 0.11);
    max-width: 320px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    cursor: pointer;
  }
  tbody tr:hover td {
    background: rgba(255, 255, 255, 0.04);
  }
  tbody td.selected {
    outline: 1px solid var(--vscode-focusBorder, #007acc);
    outline-offset: -1px;
  }
  .null-val { opacity: 0.42; font-style: italic; }
  .num-val {
    text-align: right;
    font-variant-numeric: tabular-nums;
    color: var(--vscode-debugTokenExpression-number, #b5cea8);
  }
  .bool-val { color: var(--vscode-debugTokenExpression-boolean, #569cd6); }
  .json-val { opacity: 0.9; }
  .empty-state {
    padding: 28px 16px;
    text-align: center;
    opacity: 0.55;
    font-size: 12px;
  }
  /* Slide-up cell inspector drawer */
  .drawer {
    display: none;
    flex-direction: column;
    max-height: 36vh;
    border-top: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.28));
    background: var(--vscode-sideBar-background, var(--vscode-editor-background));
    flex-shrink: 0;
  }
  .drawer.open { display: flex; }
  .drawer-bar {
    height: 28px;
    padding: 0 10px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid rgba(128,128,128,0.14);
    font-size: 11px;
  }
  .drawer-title {
    font-family: var(--vscode-editor-font-family, monospace);
    font-weight: 600;
    opacity: 0.85;
  }
  .drawer-spacer { flex: 1; }
  .drawer-body {
    margin: 0;
    padding: 8px 12px;
    overflow: auto;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    line-height: 1.45;
    white-space: pre-wrap;
    word-break: break-word;
  }
</style>
</head>
<body>
  <div class="topbar">
    <span class="tbl-name">${safeTable}</span>
    <span class="meta" id="metaInfo">loading…</span>
    <textarea class="sql-input" id="sqlInput" rows="1" spellcheck="false" placeholder="WHERE ... or SELECT * FROM ${safeTable} LIMIT 100 (Enter to run)"></textarea>
    <div class="actions">
      <button class="icon-btn" id="runBtn" title="Run SQL (Enter)">▶</button>
      <button class="icon-btn" id="dryRunBtn" title="Dry-Run 5 rows (fg preview --limit 5)">⚡</button>
      <button class="icon-btn" id="copyCsvBtn" title="Copy results as CSV">📋</button>
    </div>
  </div>

  <div class="banner" id="banner"></div>

  <div class="grid-wrap" id="gridWrap">
    <div class="empty-state">Loading ${safeTable}…</div>
  </div>

  <div class="drawer" id="drawer">
    <div class="drawer-bar">
      <span class="drawer-title" id="drawerTitle"></span>
      <span class="drawer-spacer"></span>
      <button class="icon-btn" id="drawerCopyBtn" title="Copy value">Copy</button>
      <button class="icon-btn" id="drawerCloseBtn" title="Close">×</button>
    </div>
    <pre class="drawer-body" id="drawerBody"></pre>
  </div>

<script>
  const vscode = acquireVsCodeApi();
  const sqlInput = document.getElementById("sqlInput");
  const runBtn = document.getElementById("runBtn");
  const dryRunBtn = document.getElementById("dryRunBtn");
  const copyCsvBtn = document.getElementById("copyCsvBtn");
  const banner = document.getElementById("banner");
  const gridWrap = document.getElementById("gridWrap");
  const metaInfo = document.getElementById("metaInfo");
  const drawer = document.getElementById("drawer");
  const drawerTitle = document.getElementById("drawerTitle");
  const drawerBody = document.getElementById("drawerBody");
  const drawerCopyBtn = document.getElementById("drawerCopyBtn");
  const drawerCloseBtn = document.getElementById("drawerCloseBtn");

  let currentColumns = ${initialColsJson};
  let currentRows = [];
  let sortCol = null;
  let sortAsc = true;
  let selectedTd = null;
  let drawerRawText = "";

  function isNumericColumn(col, rows) {
    let seen = false;
    for (let i = 0; i < Math.min(rows.length, 30); i++) {
      const v = rows[i][col];
      if (v === null || v === undefined) continue;
      if (typeof v !== "number") return false;
      seen = true;
    }
    return seen;
  }

  function openCellDrawer(col, rowIdx, val, td) {
    if (selectedTd) selectedTd.classList.remove("selected");
    selectedTd = td;
    td.classList.add("selected");
    drawerTitle.textContent = col + " · row " + (rowIdx + 1);
    if (val === null || val === undefined) {
      drawerRawText = "null";
    } else if (typeof val === "object") {
      drawerRawText = JSON.stringify(val, null, 2);
    } else {
      drawerRawText = String(val);
    }
    drawerBody.textContent = drawerRawText;
    drawer.classList.add("open");
  }

  function renderGrid() {
    if (!currentRows.length) {
      gridWrap.innerHTML = '<div class="empty-state">No rows returned.</div>';
      return;
    }

    const rowsToShow = [...currentRows];
    if (sortCol !== null) {
      rowsToShow.sort((a, b) => {
        const av = a[sortCol];
        const bv = b[sortCol];
        if (av === bv) return 0;
        if (av === null || av === undefined) return 1;
        if (bv === null || bv === undefined) return -1;
        if (typeof av === "number" && typeof bv === "number") {
          return sortAsc ? av - bv : bv - av;
        }
        const sa = typeof av === "object" ? JSON.stringify(av) : String(av);
        const sb = typeof bv === "object" ? JSON.stringify(bv) : String(bv);
        return sortAsc ? sa.localeCompare(sb) : sb.localeCompare(sa);
      });
    }

    const numericCols = new Set(currentColumns.filter((c) => isNumericColumn(c, rowsToShow)));
    const table = document.createElement("table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");

    for (const col of currentColumns) {
      const th = document.createElement("th");
      if (numericCols.has(col)) th.className = "num-col";
      const arrow = sortCol === col ? (sortAsc ? " ↑" : " ↓") : "";
      th.textContent = col + arrow;
      th.addEventListener("click", () => {
        if (sortCol === col) sortAsc = !sortAsc;
        else { sortCol = col; sortAsc = true; }
        renderGrid();
      });
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    rowsToShow.forEach((row, rowIdx) => {
      const tr = document.createElement("tr");
      for (const col of currentColumns) {
        const td = document.createElement("td");
        const val = row[col];
        if (val === null || val === undefined) {
          td.className = "null-val";
          td.textContent = "null";
        } else if (typeof val === "number") {
          td.className = "num-val";
          td.textContent = String(val);
        } else if (typeof val === "boolean") {
          td.className = "bool-val";
          td.textContent = String(val);
        } else if (typeof val === "object") {
          td.className = "json-val";
          const s = JSON.stringify(val);
          td.textContent = s.length > 80 ? s.slice(0, 80) + "…" : s;
        } else {
          td.textContent = String(val);
        }
        td.addEventListener("click", () => openCellDrawer(col, rowIdx, val, td));
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);

    gridWrap.innerHTML = "";
    gridWrap.appendChild(table);
  }

  function toCsv() {
    if (!currentColumns.length) return "";
    const esc = (v) => {
      if (v === null || v === undefined) return "";
      const s = typeof v === "object" ? JSON.stringify(v) : String(v);
      return /[",\\r\\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
    };
    const lines = [currentColumns.map(esc).join(",")];
    for (const r of currentRows) {
      lines.push(currentColumns.map((c) => esc(r[c])).join(","));
    }
    return lines.join("\\n");
  }

  function runSql() {
    banner.style.display = "none";
    metaInfo.textContent = "running…";
    vscode.postMessage({ type: "runSql", query: sqlInput.value });
  }

  function runDryPreview() {
    banner.style.display = "none";
    metaInfo.textContent = "dry-run…";
    vscode.postMessage({ type: "dryRun", limit: 5 });
  }

  runBtn.addEventListener("click", runSql);
  dryRunBtn.addEventListener("click", runDryPreview);
  copyCsvBtn.addEventListener("click", () => {
    const csv = toCsv();
    if (!csv) return;
    vscode.postMessage({ type: "copy", text: csv, label: "CSV" });
  });
  drawerCopyBtn.addEventListener("click", () => {
    vscode.postMessage({ type: "copy", text: drawerRawText, label: "Cell" });
  });
  drawerCloseBtn.addEventListener("click", () => {
    drawer.classList.remove("open");
    if (selectedTd) { selectedTd.classList.remove("selected"); selectedTd = null; }
  });

  sqlInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      runSql();
    }
  });
  sqlInput.addEventListener("input", () => {
    sqlInput.style.height = "26px";
    sqlInput.style.height = Math.min(96, Math.max(26, sqlInput.scrollHeight)) + "px";
  });

  window.addEventListener("message", (event) => {
    const msg = event.data;
    if (msg.type === "result") {
      banner.style.display = "none";
      if (msg.columns && msg.columns.length > 0) currentColumns = msg.columns;
      currentRows = msg.rows || [];
      sortCol = null;
      metaInfo.textContent = currentRows.length + " rows · " + currentColumns.length + " cols · " + msg.elapsedMs + " ms";
      renderGrid();
    } else if (msg.type === "error") {
      banner.textContent = msg.message;
      banner.style.display = "block";
      metaInfo.textContent = "error";
    }
  });

  runSql();
</script>
</body>
</html>`;
}

async function openTablePreviewPanel(payload) {
  const editor = vscode.window.activeTextEditor;
  let filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  let target = payload && payload.target;
  let columns = (payload && payload.columns) || [];

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to inspect a table.");
    return;
  }

  const text = readTextCached(filePath) || (editor && editor.document.getText()) || "";
  const parsed = parseTlaneDocument(text, filePath);

  if (!target) {
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length === 0) {
      vscode.window.showInformationMessage("No tables or views found in this .tlane file.");
      return;
    }
    const picked = await vscode.window.showQuickPick(
      candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})`, item: c })),
      { placeHolder: "Select a table or view to inspect" }
    );
    if (!picked) return;
    target = picked.item.name;
    columns = (picked.item.columns || []).map((c) => c.name);
  } else if (columns.length === 0) {
    const found = parsed.lets.get(target);
    if (found && found.columns) {
      columns = found.columns.map((c) => c.name);
    }
  }

  const key = `${filePath}::${target}`;
  const existing = previewPanels.get(key);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    return;
  }

  const panel = vscode.window.createWebviewPanel(
    "tlaneTablePreview",
    target,
    vscode.ViewColumn.Beside,
    { enableScripts: true, retainContextWhenHidden: true }
  );
  previewPanels.set(key, panel);
  panel.onDidDispose(() => previewPanels.delete(key));

  panel.webview.html = buildPreviewWebviewHtml(target, columns);

  const uri = vscode.Uri.file(filePath);
  const cwd = path.dirname(filePath);

  panel.webview.onDidReceiveMessage(async (msg) => {
    if (msg.type === "copy") {
      await vscode.env.clipboard.writeText(msg.text || "");
      vscode.window.setStatusBarMessage(`Copied ${msg.label || "text"} to clipboard`, 2000);
      return;
    }

    const latestText = readTextCached(filePath) || text;
    const latestParsed = parseTlaneDocument(latestText, filePath);
    const fgBin = resolveFgBinary(uri);

    if (msg.type === "runSql") {
      const expanded = expandSqlShorthand(msg.query, target);
      const loc = resolveLocationArgs(uri, latestParsed.project, true);
      const args = ["sql", expanded, ...loc.args];
      const startMs = Date.now();

      cp.execFile(
        fgBin,
        args,
        {
          cwd,
          timeout: 30000,
          maxBuffer: 16 * 1024 * 1024,
          env: { ...process.env, FG_SQL_FORMAT: "json" },
        },
        (err, stdout, stderr) => {
          const elapsedMs = Date.now() - startMs;
          if (err) {
            const lines = (stderr || stdout || err.message || "fg sql failed")
              .split("\n")
              .map((l) => l.trim())
              .filter((l) => l && !/^(INFO|DEBUG|TRACE)\b/.test(l));
            const detail = lines[0] || err.message || "fg sql failed";
            panel.webview.postMessage({
              type: "error",
              message: `${detail} — click ⚡ for a 5-row scratch dry-run.`,
            });
            return;
          }
          try {
            const data = parseJsonRowsOutput(stdout);
            panel.webview.postMessage({
              type: "result",
              columns: data.columns,
              rows: data.rows,
              elapsedMs,
            });
          } catch (parseErr) {
            panel.webview.postMessage({
              type: "error",
              message: `Failed to parse JSON output: ${parseErr.message}`,
            });
          }
        }
      );
    } else if (msg.type === "dryRun") {
      const limit = msg.limit || 5;
      const loc = resolveLocationArgs(uri, latestParsed.project, false);
      const args = ["preview", `${filePath}::${target}`, "--limit", String(limit), ...loc.args];
      const startMs = Date.now();

      cp.execFile(
        fgBin,
        args,
        { cwd, timeout: 60000, maxBuffer: 16 * 1024 * 1024 },
        (err, stdout, stderr) => {
          const elapsedMs = Date.now() - startMs;
          if (err) {
            const lines = (stderr || stdout || err.message || "fg preview failed")
              .split("\n")
              .map((l) => l.trim())
              .filter((l) => l && !/^(INFO|DEBUG|TRACE)\b/.test(l));
            const detail = lines[0] || err.message || "fg preview failed";
            panel.webview.postMessage({ type: "error", message: detail });
            return;
          }
          try {
            const data = parseJsonRowsOutput(stdout);
            panel.webview.postMessage({
              type: "result",
              columns: data.columns,
              rows: data.rows,
              elapsedMs,
            });
          } catch (parseErr) {
            panel.webview.postMessage({
              type: "error",
              message: `Failed to parse preview JSON: ${parseErr.message}`,
            });
          }
        }
      );
    }
  });
}

// ---------------------------------------------------------------------------
// Direct ProcessExecution Runner (`▶ Run` — NEVER invokes bash `fg` builtin!)
// ---------------------------------------------------------------------------

function executeFgRunTask(payload) {
  const editor = vscode.window.activeTextEditor;
  const filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  if (!filePath) {
    vscode.window.showWarningMessage("No active .tlane file.");
    return;
  }

  const uri = vscode.Uri.file(filePath);
  const absFgPath = resolveFgBinary(uri);
  if (absFgPath === "fg") {
    vscode.window.showErrorMessage(
      'Could not locate the Fieldgraph `fg` binary. Set "tlane.fgPath" to its absolute path.'
    );
    return;
  }

  const loc = resolveLocationArgs(uri, null, false);
  const target = payload && payload.target;
  const spec = target ? `${filePath}::${target}` : filePath;
  const args = ["run", spec, ...loc.args];
  const cwd = path.dirname(filePath);
  const scope = vscode.workspace.getWorkspaceFolder(uri) || vscode.TaskScope.Workspace;
  const label = target ? `run ${target}` : `run ${path.basename(filePath)}`;

  const task = new vscode.Task(
    { type: "tlane", target: target || "" },
    scope,
    label,
    "Fieldgraph",
    new vscode.ProcessExecution(absFgPath, args, { cwd })
  );
  task.presentationOptions = {
    reveal: vscode.TaskRevealKind.Always,
    panel: vscode.TaskPanelKind.Shared,
    clear: false,
  };
  vscode.tasks.executeTask(task);
}

async function openTableExplorerCommand(context, payload, helpers) {
  const editor = vscode.window.activeTextEditor;
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    null;
  let target = payload && payload.target;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) {
      filePath = openTlane.uri.fsPath;
    } else if (target && vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders.length > 0) {
      filePath = path.join(vscode.workspace.workspaceFolders[0].uri.fsPath, "__store__.tlane");
    }
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to inspect a table.");
    return;
  }

  const text =
    readTextCached(filePath) ||
    (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : "") ||
    "";
  const parsed = parseTlaneDocument(text, filePath);

  if (!target) {
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length === 0) {
      vscode.window.showInformationMessage("No tables or views found in this .tlane file.");
      return;
    }
    const picked = await vscode.window.showQuickPick(
      candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})`, item: c })),
      { placeHolder: "Select a table or view to inspect" }
    );
    if (!picked) return;
    target = picked.item.name;
  }

  const syncSummary = summarizeTablePlan(filePath, target);
  return openTableExplorer(context, {
    uri: vscode.Uri.file(filePath),
    tableName: target,
    parsed,
    syncSummary,
    helpers,
  });
}

function openDagViewCommand(context, payload, helpers) {
  const editor = vscode.window.activeTextEditor;
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    null;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) filePath = openTlane.uri.fsPath;
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to view its Pipeline DAG.");
    return;
  }

  const uri = vscode.Uri.file(filePath);
  const text =
    (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : null) ||
    readTextCached(filePath) ||
    "";
  const parsed = parseTlaneDocument(text, filePath);
  const planState = planCache.get(filePath) || null;

  return openDagView(context, {
    uri,
    parsed,
    planState,
    helpers,
  });
}

// ---------------------------------------------------------------------------
// Extension Activation
// ---------------------------------------------------------------------------

function activate(context) {
  const selector = { language: LANGUAGE_ID, scheme: "file" };
  const diagnosticCollection = vscode.languages.createDiagnosticCollection(LANGUAGE_ID);
  outputChannel = vscode.window.createOutputChannel("Fieldgraph");
  planDecos = createPlanDecorations();
  statusBarItem = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left, 100);
  statusBarItem.command = "tlane.showPlanDiff";

  context.subscriptions.push(
    diagnosticCollection,
    outputChannel,
    planDecos.cached,
    planDecos.stale,
    planDecos.fresh,
    statusBarItem,
    codeLensEmitter
  );

  // Start optional `fg lsp` client when enabled (falls back gracefully if unavailable)
  const initCfg = vscode.workspace.getConfiguration("tlane");
  if (initCfg.get("enableLsp", true)) {
    lspClient = createLspClient(() => resolveFgBinary(), outputChannel);
    lspClient.attachToWorkspace(context, LANGUAGE_ID);
    lspClient.start();
  }

  const sharedHelpers = {
    resolveFgBinary,
    resolveLocationArgs,
    parseTlaneDocument,
    parseJsonRowsOutput,
    readTextCached,
    summarizeTablePlan,
    executeFgRunTask,
    runFgPlan,
    planCache,
    getPlanState: (filePath) => planCache.get(filePath) || null,
    openTableExplorer,
  };

  // Register Activity Bar Sidebar (4 TreeViews + profile/store/job/revealRange commands)
  sidebarHandle = registerSidebar(context, sharedHelpers);

  context.subscriptions.push(
    vscode.workspace.onDidOpenTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        runFgCheck(doc, diagnosticCollection, false);
        runFgPlan(doc);
      }
    }),
    vscode.workspace.onDidChangeTextDocument((event) => {
      if (event.document.languageId === LANGUAGE_ID && event.contentChanges.length > 0) {
        scheduleLiveLint(event.document, diagnosticCollection);
      }
    }),
    vscode.workspace.onDidSaveTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        cancelLiveLint(doc.uri.fsPath);
        hoverPreviewCache.clear();
        runFgCheck(doc, diagnosticCollection, false);
        runFgPlan(doc);
      } else if (doc.uri.scheme === "file" && doc.uri.fsPath.endsWith(".py")) {
        fileCache.delete(doc.uri.fsPath);
        hoverPreviewCache.clear();
        for (const openDoc of vscode.workspace.textDocuments) {
          if (openDoc.languageId === LANGUAGE_ID && openDoc.uri.scheme === "file") {
            runFgCheck(openDoc, diagnosticCollection, openDoc.isDirty);
          }
        }
        refreshPlansForOpenTlaneDocs();
      }
    }),
    vscode.workspace.onDidCloseTextDocument((doc) => {
      cancelLiveLint(doc.uri.fsPath);
      removeFileQuietly(getLintTempPath(doc.uri.fsPath));
      diagnosticCollection.delete(doc.uri);
      planCache.delete(doc.uri.fsPath);
      lintSeq.delete(doc.uri.fsPath);
    }),
    vscode.window.onDidChangeActiveTextEditor((editor) => {
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        applyPlanDecorationsToEditor(editor);
        if (!planCache.has(editor.document.uri.fsPath)) {
          runFgPlan(editor.document);
        }
      }
      updateStatusBarForActiveEditor();
    })
  );

  for (const doc of vscode.workspace.textDocuments) {
    if (doc.languageId === LANGUAGE_ID) {
      runFgCheck(doc, diagnosticCollection);
      runFgPlan(doc);
    }
  }
  updateStatusBarForActiveEditor();

  // Language providers
  context.subscriptions.push(
    vscode.languages.registerDocumentSemanticTokensProvider(
      selector,
      new TlaneSemanticTokensProvider(),
      SEMANTIC_LEGEND
    ),
    vscode.languages.registerInlayHintsProvider(selector, new TlaneInlayHintsProvider()),
    vscode.languages.registerCodeActionsProvider(selector, new TlaneCodeActionProvider()),
    vscode.languages.registerDocumentFormattingEditProvider(
      selector,
      new TlaneDocumentFormattingEditProvider()
    ),
    vscode.languages.registerDefinitionProvider(selector, new TlaneDefinitionProvider()),
    vscode.languages.registerHoverProvider(selector, new TlaneHoverProvider()),
    vscode.languages.registerCodeLensProvider(selector, new TlaneCodeLensProvider()),
    vscode.languages.registerCompletionItemProvider(selector, new TlaneCompletionProvider(), "."),
    vscode.languages.registerDocumentSymbolProvider(selector, new TlaneDocumentSymbolProvider())
  );

  // Commands
  context.subscriptions.push(
    vscode.commands.registerCommand("tlane.runTarget", (payload) => executeFgRunTask(payload)),
    vscode.commands.registerCommand("tlane.previewTable", (payload) =>
      openTableExplorerCommand(context, payload, sharedHelpers)
    ),
    vscode.commands.registerCommand("tlane.openDag", (payload) =>
      openDagViewCommand(context, payload, sharedHelpers)
    ),
    vscode.commands.registerCommand("tlane.showPlanDiff", (payload) => openPlanDiffPanel(payload)),
    vscode.commands.registerCommand("tlane.refreshPlan", (payload) => {
      if (payload && payload.filePath) {
        const doc = vscode.workspace.textDocuments.find((d) => d.uri.fsPath === payload.filePath);
        if (doc) {
          runFgPlan(doc);
          return;
        }
      }
      const editor = vscode.window.activeTextEditor;
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        runFgPlan(editor.document);
      } else {
        refreshPlansForOpenTlaneDocs();
      }
    }),
    vscode.commands.registerCommand("tlane.checkFile", () => {
      const editor = vscode.window.activeTextEditor;
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        runFgCheck(editor.document, diagnosticCollection);
      } else {
        vscode.window.showInformationMessage("Open a .tlane file to run fg check.");
      }
    })
  );
}

function deactivate() {
  if (lspClient) {
    lspClient.dispose();
    lspClient = null;
  }
  sidebarHandle = null;
  for (const timer of lintTimers.values()) clearTimeout(timer);
  lintTimers.clear();
  lintSeq.clear();
  fileCache.clear();
  planCache.clear();
  hoverPreviewCache.clear();
  previewPanels.clear();
  planDiffPanels.clear();
}

module.exports = {
  activate,
  deactivate,
  _internals: {
    resolveFgBinary,
    parseTlaneDocument,
    collectSemanticTokens,
    parseFgCheckDiagnostics,
    getLintTempPath,
    parsePlanJson,
    expandSqlShorthand,
    parseJsonRowsOutput,
    formatHoverMarkdownTable,
    buildPreviewWebviewHtml,
    buildPlanDiffWebviewHtml,
  },
};
