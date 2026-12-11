"use strict";

const SYNTAX_HOVER_DOCS = {
  // 19 Keywords
  project: {
    title: "Keyword `project`",
    desc: "Declares the Fieldgraph project name and optional store or cluster target (`.trun` manifest).",
    example: 'project("rag_pipeline", store = "./.fg")',
  },
  namespace: {
    title: "Keyword `namespace`",
    desc: "Sets the file's table namespace (`<project>.<namespace>.<table>`); defaults to the `.tlane` file stem.",
    example: "namespace hf",
  },
  vars: {
    title: "Keyword `vars`",
    desc: "Loads a `.tvar` file of scalar variables, secrets, and table seeds into a `.trun` manifest.",
    example: "vars ./dev.tvar",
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
    desc: "Binds a table, inline data table, SQL view, loop, or value with a storage tier sigil (`$~=`, `$=`, `~=`, or `=`).",
    example: "let chunks $= { from chunk_doc(docs.text) }",
  },
  type: {
    title: "Keyword `type`",
    desc: "Declares a named record schema (`type Clip { id: str, ... }`) or union alias (`type Doc = Text | Image`) with structural subtyping; generates typed Python/Arrow models via `fg codegen`.",
    example: "type Clip { id: str, audio: blob, text: str }\nlet clips $~= Clip",
  },
  op: {
    title: "Keyword `op`",
    desc: "Declares a first-class configured stateful Python op (binds `__init__` kwargs; calls bind `__call__` args).",
    example: 'op nemotron_verbatim = VerbatimTranscriber(model = "nemotron-v1")',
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
    desc: "Declares a long-lived stateful Python RPC actor instance (binds `__init__` kwargs and handles concurrent `__call__` RPCs).",
    example: "actor reward_actor = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)",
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
    desc: 'Configures execution options (batching, concurrency, retries, `cache = "value" | "group"`) for an op without invalidating its cache key.',
    example: 'tune embed_chunks(batch = Batch(max_items = 32), concurrency = 4, cache = "value")',
  },
  storage: {
    title: "Keyword `storage`",
    desc: "Configures table storage layout and tier overrides (`cache`, `disk`, `index`, `store`, `doc`) without changing op keys.",
    example: 'storage chunks(cache = true, disk = true, index = ["doc_type"])',
  },
  worker: {
    title: "Keyword `worker`",
    desc: "Defines a worker pool and placement policy (replica count, VRAM, RAM, CPU) for a set of ops. Python dependencies are declared per-file via PEP 723 `# /// script`.",
    example: "worker gpu_pool(ops = [embed_chunks], vram = 8GB, ram = 16GB, count = 2)",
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
    example: 'let min_score = param("min_score", 0.4)',
  },
  from_jsonl: {
    title: "Built-in `from_jsonl(...)`",
    desc: "Loads table seed rows from a local or remote JSONL file in a `.tvar` file.",
    example: 'gold_eval = from_jsonl("./gold_eval.jsonl")',
  },
  from_parquet: {
    title: "Built-in `from_parquet(...)`",
    desc: "Loads table seed rows from a Parquet file in a `.tvar` file.",
    example: 'big_eval = from_parquet("./gold_eval.parquet")',
  },
  from_store: {
    title: "Built-in `from_store(...)`",
    desc: "Binds a mutable Fieldgraph-managed root source (`fg table append` / `fg table upsert` / `fg table delete`) in a `.tvar` file.",
    example: 'cases = from_store("cases")',
  },
  trun: {
    title: "File Format `.trun`",
    desc: "Runtime & deployment manifest (`import`, `project`, `vars`, `tune`, `worker`, `storage`, `run`) — never invalidates cache keys.",
    example: "import ./train_rl.tlane\nvars ./dev.tvar\nrun nightly(metrics)",
  },
  tvar: {
    title: "File Format `.tvar`",
    desc: "Environment-specific scalar variables, `secret(...)` bindings, and table seeds (inline rows, `from_jsonl`, `from_parquet`, `from_store`).",
    example: 'gpu_count = 0\ngold_eval = from_jsonl("./gold_eval.jsonl")',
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
    desc: "List of ops, `fn.*` graph scopes, or `\"*\"` catch-all assigned to this worker pool. Narrower assignments win.",
    example: "worker gpu_pool(ops = [embed, enrich.*], vram = 12GB, ram = 24GB)",
  },
  cpu: {
    title: "Option `cpu` (`worker`)",
    desc: "CPU cores reserved per worker process (default `1`). Placement option — never invalidates cache.",
    example: "worker analysis(ops = [score], cpu = 4, ram = 8GB, count = 4)",
  },
  vram: {
    title: "Option `vram` (`worker`)",
    desc: "GPU VRAM budget per worker process (`4GB`, `12GB`, `24GB`). Setting `vram` schedules on GPU nodes. Never invalidates cache.",
    example: "worker gpu_pool(ops = [embed], vram = 12GB, ram = 24GB, count = 2)",
  },
  ram: {
    title: "Option `ram` (`worker`)",
    desc: "RAM budget per worker process (`512MB`, `4GB`, `24GB`; default `4GB`). Enforced by cgroup/RSS watcher.",
    example: "worker gpu_pool(ops = [embed], vram = 12GB, ram = 24GB)",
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
  cache: {
    title: "Option `cache` (`tune` / `storage`)",
    desc: 'In `tune`: overrides auto value-indexing (`cache = "value"` for per-value global index, `cache = "group"` for group-only skip). In `storage`: overrides per-target caching (`cache = true | false`). Never invalidates op keys.',
    example: 'tune embed(cache = "value")\nstorage clips(cache = true, disk = true)',
  },
  disk: {
    title: "Option `disk` (`storage`)",
    desc: "Overrides per-target disk persistence / local worker NVMe caching in `.trun` (`disk = true | false`) without invalidating op keys.",
    example: "storage clips(cache = true, disk = true)",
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
  description: {
    title: "Option `description` (`run`)",
    desc: "Self-contained, context-free explanation of what this run produces and why (stored in `fg.jobs.description` and shown in Run IDE / SQL).",
    example: 'run hn_nlp_corpus(hn_stories, top_articles, description = "Fetch top Hacker News stories, scrape HTML, compute readability and top-term analytics")',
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

module.exports = {
  SYNTAX_HOVER_DOCS,
};
