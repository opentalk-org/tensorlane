---
name: fieldgraph
description: Use whenever working on a Fieldgraph project, `.tlane`/`.trun`/`.tvar` files, `fg` CLI commands (`fg check`, `fg run`, `fg status`, `fg explain`, `fg sql`, `fg codegen`, `fg table`, `fg job`, `fg cluster`), or code importing `fieldgraph`. Covers modern `.tlane`/`.trun`/`.tvar` pipeline authoring, strict-by-default typing, minimal-input cache-safe op design, banned anti-patterns, zero-copy external Parquet roots, SQL inspection (`fg.tables`, `fg.ops WHERE current`, `fg.errors`), and debugging failed or slow jobs.
---

# Fieldgraph

Fieldgraph is a streaming dataflow and ML pipeline runtime: ordered, versioned Lance tables, DataFusion SQL views, a per-cell cache keyed by reached Python code + package versions + input values, and Rust-coordinated execution across local or remote workers.

Pipelines are declared in **`.tlane`**, configured for execution in **`.trun`**, and seeded/parameterized in **`.tvar`**. Local/cross-repo sources are configured in **`fg.toml`** (with git-ignored dev overrides in `fg.local.toml`).

---

## Core Architecture (`.tlane` / `.trun` / `.tvar`)

| File | Purpose | Allowed constructs |
|---|---|---|
| `fg.toml` | **Source & manifest config** | `[sources]` (`name = "./path"` or `github:org/repo@sha`), `[profiles.*]`, `[[codegen]]` |
| `*.tlane` | **Topology** (portable, no cluster/env config) | `namespace`, `import`, `from python("src:path.py") import ...`, `type`, `op`, `actor`, `fn`, `let` |
| `*.trun` | **Runtime manifest** (where/how to run) | `import`, `vars`, `project(...)`, `tune`, `storage`, `worker`, `run` |
| `*.tvar` | **Environment & data seeds** (dev/prod swap) | Scalars, `secret("ENV")`, inline tables, `.jsonl` seeds, zero-copy `.parquet` roots, `from_store("name")` mutable sources |

### Tiers & Tables
- `=` (`Ephemeral`) — RAM only, recomputed on a new run, not a target.
- `~=` (`Cached`) — persists cells when reached by a downstream target so later runs cache-hit; not a top-level target.
- `$=` (`Stored`) — stored in project store + cached + top-level target.
- `$~=` (`DiskCached`) — stored + cached + local worker NVMe disk cache (large media/audio/embeddings).
- Per-environment storage/cache override in `.trun`: `storage target(cache = true|false, disk = true|false, index = [...])` and `tune op(cache = "value" | "group")` override caching/indexing without editing `.tlane` or invalidating op keys.
- Multi-writer union: `from [...table_a, ...table_b]` merges rows from multiple sources into one table.
- Reuse `.tlane` `fn` macros instead of copy-pasting dozens of near-identical `.tlane` files.

---

## NON-NEGOTIABLE RULES — VIOLATING ANY OF THESE IS AN IMMEDIATE REJECTION

1. **ALWAYS BATCH FOR REAL — FAKE BATCHING (`for ... in zip(...)`) IS STRICTLY FORBIDDEN.**
   - Accepting `list[T]` and running a `for x in zip(...)` loop over a neural model 1 row at a time is **NEVER ALLOWED**.
   - **No excuse about upstream wrappers:** If a library's convenience wrapper (`KPipeline.__call__`, `TTS.synthesize`, `AukInfer.generate`, etc.) only wraps `batch=1`, you **MUST** inspect the underlying PyTorch / ONNX / MLX `forward()` source and write a real batched forward pass (length-sorted, padded, masked, `pack_padded_sequence` for BiLSTMs, per-row `torch.Generator`).
   - The *only* valid exception is a remote HTTP API or a frozen compiled binary/ONNX graph whose static input tensor literally lacks a batch or attention-mask axis — and you must verify that on the actual graph/source, never guess.
2. **NO MODEL URIS / `HF_URI` / `HF_FILES` HARDCODED INSIDE PYTHON OPS.**
   - Model URIs, revisions, and file globs belong **ONLY** in `.tlane` via `fieldgraph.assets.asset("hf://org/repo@<sha>", files = [...])`, NEVER as module constants inside Python op files.
   - A Python op takes `model_dir: Path` (and optional `checkpoint: Path | None`) and knows **nothing** about Hugging Face repos or URLs.
3. **ZERO IGNORED OR FAKE PARAMETERS.**
   - Every parameter on `__init__` and `__call__` (`precision`, `seed`, `language`, `voice_id`, `checkpoint`, etc.) MUST actually be enforced. Never accept `precision="int8"` and silently run `bf16`, never accept `language` and ignore it, never call a global seed helper that doesn't actually seed the model.
4. **ZERO HIDDEN DOWNLOADS — INCLUDING TRANSITIVE DEPENDENCIES.**
   - Every `from_pretrained(...)` MUST pass `local_files_only=True`. Inspect transitive libraries (e.g. BERT/G2P/vocoder sub-models) and pass explicit local `asset(...)` directories for EVERY weight/tokenizer file. Never call `hf_hub_download`, `snapshot_download`, `urllib.request`, `nltk.download`, or `git clone` inside an op.
5. **ALWAYS VERIFY E2E WITH REAL `fg run` — NEVER FAKE E2E WITH AD-HOC RUNNERS.**
   - Never treat a standalone Python script calling op classes directly as E2E verification. Always run `fg run` (including on remote/GPU nodes with a matching Linux `fg` binary) so `.tlane` assets, worker envs, `Path`/`Blob` materialization, and cache hits are genuinely exercised.
6. **NO HAND-WRITTEN PYTHON RECORD TYPES, NO 1-FIELD WRAPPERS, NO `status`+`error`/`reason` WRAPPERS, NO WHOLE-TABLE `op(tbl)` DUMPING.**
   - Every custom record/union type passed into or returned from a Python op MUST be declared as `type Name { ... }` in `.tlane` and generated into a single `.py` file via `[[codegen]]` (`file`, `out`, `style`) in `fg.toml` (`fg codegen --all`). `fg check` unconditionally rejects undeclared Python custom types.
   - `fg check` rejects 1-field `type` wrappers (return primitives directly), `status`+`error`/`reason` wrapper types (filter in SQL and let real failures raise into `fg.errors`), nesting depth > 2, and passing a whole table (`op(tbl)`) into a per-row op (pass only explicit columns `op(tbl.a, tbl.b)`).
   - **Data modeling (Postgres rule — columns vs flat `type` vs child table):**

| Shape | Put it in... | Why |
|---|---|---|
| Independent values, heavy payloads (`path`, `blob`, `list[float]` embeddings), or fields read by different ops | **Top-level table columns** | Lance projects columns without reading unused data; per-cell cache only hashes columns an op actually reads |
| Cohesive fixed-shape scalars produced & consumed together (e.g. `Emotions` with 60 floats, `NisqaScores`) | **Flat 1-level `type`** (primitives only) | One producer, one cache key, zero nesting overhead |
| Variable-length records you filter, aggregate, join, or run per-item ops on | **Separate child table** (1→N generator op, joined on parent `_id`) | First-class SQL & per-item caching; avoids `UNNEST` and tiny nested element types |
| Opaque list handoff never queried in SQL (1 consumer reads it whole) | **Depth-2 `type`** (`list[FlatStruct]`) | Max allowed depth; never nest ≥ 3 levels (`fg check` rejects depth > 2) |
| Mixed bag ("Everything": `audio` + `text` + unrelated metadata) | **Never** | Poisons downstream cache keys and triggers `fg check` heavy-mix / disjoint-reader warnings |

---

## Banned Anti-Patterns (Never Do These)

1. **No bare `dict`, `list[dict]`, `Iterator[dict]`, `Any`, `object`, or `TypedDict(..., total=False)`.**
   - `fg check` rejects untyped/bare `dict`/`Any`/`object` in op parameters and return types.
   - Never use `TypedDict(..., total=False)` to dodge missing-field checks; every field must be explicitly required or explicitly `T | None`.
   - Never write runtime dict-or-dataclass shims (`_row()`, `_dict()`, `_get()`) — fix the type contract once.
2. **No whole-row dumping or pipeline-specific container inputs (`fn(table)` / `TakeRow`).**
   - Every unused column passed into an op enters its cache key — editing unrelated metadata invalidates and recomputes expensive GPU ops.
   - Prefer **primitive-first op boundaries** (`Path`, `bytes`, `str`, `int`, `float`, `list[float]`) or narrow domain structs — never pipeline-specific container rows (`TakeRow`, `GeneratedAudio`) that couple unrelated ops together.
3. **No non-deterministic fields inside cached outputs.**
   - Never put wall-clock `elapsed_s`, timestamps, or random temp paths inside a cached output struct (`GeneratedAudio`) that downstream ops read — it poisons every downstream cache key on rerun.
4. **No `../` relative Python imports.**
   - `from python("../...")` is unconditionally rejected. Declare named sources in `fg.toml` (`[sources] pkg = "./pkg"`) and import via `from python("pkg:mod.py") import fn`.
5. **No god-structs (`ScoreRow` with 59 optional fields) or JSON/dict blobs for relational data.**
   - Split wide output records into narrow per-op dataclasses (`MosScore`, `AcousticMetrics`, `TranscriptMetrics`).
   - Don't stuff lookup maps (`paired_audio: dict[str, PairedAudio]`) onto a parent table — model them as a separate table joined in SQL on `(speaker, case_id)`.
   - Don't `array_agg` entire structs into Python just to compute means/counts — do `AVG` / `COUNT FILTER` in SQL, and only `array_agg` the specific scalar/vector columns Python genuinely needs.
6. **No op factories, string dispatchers, or passing ops as arguments.**
   - Never write `op x = make_op(...)` or `Synth(name = "kokoro")` (breaks op-key isolation and per-adapter worker envs).
   - Expose one plain typed function or stateful class per implementation and import it directly.
7. **No `status`/`reason`/`error` wrapper structs or swallowing exceptions.**
   - Never embed `status`/`reason`/`error` fields in every output dataclass or `except Exception:` into cached error sentinels (`"error"` / `None` / `-1`) — returned values are cached forever.
   - Return pure data outputs, filter invalid rows in SQL (`WHERE audio IS NOT NULL`), and let real failures raise so Fieldgraph retries them and logs them in `fg.errors`.
8. **No global `@cache` singletons, hardcoded module constants, or `/tmp` leaks.**
   - Use stateful `op name = ModelClass(...)` (`__init__` with typed defaults for model IDs, revisions, checkpoints; `__call__` for inference) instead of `@cache`/`@lru_cache` singletons that pin VRAM forever.
   - Put batch sizes in `.trun` (`tune`), never hardcoded `ROWS = 16` or module-level config constants inside Python.
   - Return `bytes` / typed `Blob` outputs rather than leaking `tempfile.mkdtemp(...)` paths in `/tmp`.
   - Never pass `Path()` (`.`, CWD) as a placeholder for an absent `Path | None` field — Fieldgraph's directory embedder will archive the entire working directory. Always pass `None`.
9. **No runtime `sys.path`, `sys.modules`, or `git checkout` hacks.**
   - Never call `sys.path.insert(0, checkout(...))`, `sys.path.append(...)`, or mutate `sys.modules[...]` inside op code — pin external repos and libraries in each file's PEP 723 `# /// script` header instead.
10. **No out-of-band processing, hidden caches, or raw local path strings.**
    - Never run ad-hoc `curl`, `wget`, `huggingface-cli download` into `~/.cache`, or one-off prep scripts outside the pipeline to "work around" a stall — it breaks reproducibility on every other machine/node.
    - **Never build hidden caches outside Fieldgraph** (e.g. `~/.cache/my_app/...`, custom `diskcache`/SQLite caches): Fieldgraph's tiers (`~=` / `$=` / `$~=`) own caching, invalidation, and `fg store gc`.
    - **Never pass raw local filesystem path strings (`"/data/weights.bin"`) into ops**: Fieldgraph hashes the string, not the file contents (silent stale cache if the file changes, `FileNotFoundError` on remote nodes). Local files must enter through versioned/content-hashed root tables (`.tvar` / `fg table`), and public Hugging Face models / remote assets through the preimplemented `fieldgraph.assets.asset("hf://org/repo@<commit-sha>", files = [...])` op (prefer `~=` or `=` over `$=` for public HF weights so you don't duplicate multi-GB public models into your own store).
11. **No `_v2` / `_new` / `_fixed` copies or stale compat shims.**
    - Edit ops and schemas in place; Fieldgraph tracks history and recomputes only affected cells.
12. **No `.trun` micromanagement, bloated PEP 723 headers, or `SELECT *` carrying dead columns.**
    - Project explicit columns in SQL views (avoid `SELECT *` dragging dead metadata downstream).
    - Keep `batch`, `vram`, `ram`, `count` in `.trun` (`tune`/`worker`); never use removed `env =`, `gpu =`, or `memory =`.
    - Declare only the minimal packages each `.py` file actually imports in its PEP 723 `# /// script` header (never copy-paste GPU/scorer dependency dumps onto pure-CPU files), use plain literals (no `env(...)` spam), list only leaf targets in `run`, and use one catch-all CPU worker.
13. **Always give every `run` a clear, context-free `name` and `description`.**
    - Someone reading `fg.jobs` or the Run IDE weeks later (without opening your repo or chat history) must immediately understand **what data this run ingests, what it computes, and what it produces**.
    - **Bad:** `run test1(out)` or `description = "fix stuff"` or `description = "run after refactor"`.
    - **Good:** `run hn_nlp_corpus(hn_stories, top_articles, trending_domains, description = "Fetch top 50 Hacker News stories, scrape article HTML, extract clean text and outbound links, and compute readability/TF-IDF analytics")` or `run audio_vad_transcribe(recordings, description = "Run Silero VAD and Whisper v3 transcription across all newly ingested podcast and YouTube audio recordings")`.
    - Same rule applies to CLI (`fg run --description "..."`) and Python (`p.run_lane(..., description="...")`).

---

## Reusability Rules (Cross-Project Ops & Subgraphs)

Design every op and `.tlane` module so another repository can import and reuse it without editing Python code:

1. **Primitive-first op boundaries (loaded media, `Path` only for multi-GB assets)**: Ops take primitives (`bytes`, `str`, `int`, `float`, `list[float]`) or narrow typed arrays/structs (`Audio(samples, sample_rate)`) — never pipeline-specific container rows (`TakeRow`, `GeneratedAudio`). Pass per-row media (audio, images, embeddings) **loaded in memory** (zero `/tmp` round-trips, zero-copy Arrow IPC); reserve `Path` for multi-GB `mmap`-able assets (model checkpoints, `safetensors`, huge raw videos).
2. **Stateful `op` classes with typed `__init__` defaults**: Model IDs, revisions, and checkpoints live in `__init__` params with defaults; batch size lives in `.trun` (`tune`), never `@cache` singletons or module-level `ROWS = 16`.
3. **Zero runtime `sys.path` / `git checkout` hacks**: Pin external dependencies and repos in each file's PEP 723 `# /// script` header.
4. **Pure data outputs, SQL filtering, exceptions for errors**: Keep output dataclasses free of `status`/`reason`/`error` wrappers; filter invalid rows in SQL and let real failures raise into `fg.errors`.
5. **Reusable `.tlane` library `fn` modules**: Separate reusable subgraphs (`fn score_items(items) { ... }`) from project-specific `inputs.tlane`/`pipeline.tlane` wiring so other repos can import and call them via `fg.toml`.
6. **High-performance CPU & GPU ops (≥30% GPU HBM/FLOPs utilization, low startup, lean RAM/VRAM, zero hidden downloads)**:
   - Always batch (`list[T] -> list[U]`); vectorize CPU ops (no per-row Python loops, no per-row subprocess spawns, no thread oversubscription); keep GPU decode/sampling/stop-rules on GPU (zero per-step `.item()` syncs) and prefill shared prefixes once on `self`.
   - Accept checkpoints, tokenizers, and model directories as explicit `Path` inputs in `__init__` — never call `snapshot_download` or `git clone` inside an op.
   - Keep startup fast (direct `safetensors` load to target dtype/device; watch out for `torch.compile`/CUDA-graph startup bloat), **keep VRAM lean** (never trade VRAM for speed — `torch.inference_mode()`, native `bf16`/8-bit, paged/right-sized KV caches, CPU-offloaded large lookup tables & inactive prefix caches), support explicit `precision` in `__init__`, and keep RNG per-row deterministic. See [`references/performance.md`](references/performance.md).

---

## Good Patterns

### 1. Named sources in `fg.toml` + `fn` macro in one `.tlane` file
```toml
# fg.toml
[sources]
pkg = "./my_pkg"
```

```tlane
import ./inputs.tlane
from python("pkg:adapters/kokoro.py") import synth as synth_kokoro
from python("pkg:adapters/piper.py") import synth as synth_piper

fn adapter_takes(name, synth_fn) {
    let out = {
        from sql(adapter = name)`
            SELECT _id, text, language, seed, voice_id, reference_audio
            FROM ${requests}
            WHERE adapter = :adapter
        `
        audio $= synth_fn(out.text, out.language, out.seed, out.voice_id, out.reference_audio)
    }
    return out
}

let kokoro = adapter_takes("kokoro", synth_kokoro)
let piper = adapter_takes("piper", synth_piper)
let all_takes = { from [...kokoro, ...piper] }
```

### 2. Narrow typed op (minimal inputs, `.tlane` `type` + `fg codegen`, stateful class for GPU weights)
```tlane
// scoring.tlane
type AsrScore {
    transcript: str,
    wer: float,
}
```

```python
# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["torch", "numpy"]
# ///
from my_types import AsrScore  # generated via `fg codegen --all`


class TranscribeAndScore:
    def __init__(self) -> None:
        self.model = load_asr()

    def __call__(self, audio: list[bytes], ref_text: list[str]) -> list[AsrScore]:
        return [AsrScore(transcript=t, wer=w) for t, w in self.model.score(audio, ref_text)]
```

### 3. SQL for joins, filters, and aggregations; Python only for real compute
```tlane
let voice_summary = sql`
    SELECT
        model,
        speaker,
        AVG(utmos.utmos) AS mean_utmos,
        AVG(asr.wer) AS mean_wer,
        COUNT(*) FILTER (WHERE NOT decision.failed) AS passed
    FROM ${scored_clips}
    GROUP BY model, speaker
`
```

### 4. Minimal `.trun` runtime manifest + `.tvar` Parquet root
```tvar
// dev.tvar — zero-copy external Parquet root
raw_docs = from_parquet("hf://datasets/org/repo@main/data/*.parquet")
```

```trun
import ./pipeline.tlane
vars ./dev.tvar

project("my-project", store = env("FG_STORE", default = "./store"))

tune transcribe(batch = Batch(max_items = 32, wait = 100ms), cache = "value")
storage clips(cache = true, disk = true, index = ["model", "speaker"])

worker gpu_models(ops = [transcribe], vram = 8GB, ram = 16GB)
worker cpu(count = 8)   // catch-all for remaining ops (omit `worker` on single-node runs for elastic RAM + GPU auto-expose)
run voice_eval_all(
    voice_summary,
    description = "Transcribe and score all voice synthesis clips with ASR WER and UTMOS, then aggregate per-model and per-speaker quality metrics",
)
```

### 5. Programmatic Inspection, Cache Management & Run IDE
- **Pruned per-job snapshots:** every job records its exact executed `fg.jobs.{name, description, tlane, trun, tvar, pinned}` with `fg.toml` named Python sources canonicalized for standalone replay, inspection, and diffing.
- **Python SDK inspection & cache APIs:**
  - `p.inspect("job:<id>" | "pipeline.trun")` — AST symbols, tables, columns, views, values, and DAG edges.
  - `p.plan("pipeline.trun", target="...")` — dry-run cache/recompute/new plan without executing.
  - `p.sample("job:<id>", table, column=None, limit=25, offset=0)` & `p.trace("job:<id>", table, id=row_id)` — bounded previews and full row provenance (`row`, `errors`, `logs`).
  - `p.cache.summary()`, `p.cache.simulate_gc(mode=..., max_gb=...)`, `p.cache.gc(...)`, `p.cache.pin(...)` / `unpin(...)`, `p.cache.drop(target, dry_run=...)` — dollar-priced break-even GC and surgical cache control (preserving `fg.jobs`, `fg.ops`, `fg.calls`, and tags).
- **Run IDE (`tools/run_ide.py`):** browser workbench over any local or R2/S3 store with **Data Assets** (cross-run live SQL coverage, op versions, active errors, Monaco code, ELKjs lineage, live data), **Code** (Monaco editor with LSP + auto-live Plan), **Lineage** (ComfyUI column-socket ELKjs graph), **Data & SQL** (right-side inspector with custom audio waveform, video, pan/zoom image/SVG, sandboxed HTML preview, PDF, vector sparkline, JSON, Markdown, CSV, and binary hex viewers), **Cache Manager**, **Fleet & Live Workers**, and a **`Live`** runs filter showing only runs with current non-GC'd data.

---

## CLI Workflow & Standard Agent Loop

```sh
fg check pipeline.trun                      # strict-by-default type, SQL hygiene, and op checks
fg check --no-invalidate pipeline.trun      # CI guard: fail if any existing op_key changed
fg fmt lane/                                # canonical formatter (.tlane/.trun + SQL + long lists)
fg run pipeline.trun::all -m "Full daily refresh of voice evaluation metrics"  # run named target (--branch exp/v2 for experiment branch, --var-file prod.tvar to override)
fg run --keep my_op pipeline.trun::all      # preserve cached cells after a semantics-preserving refactor (use SQL-predicated refresh slice to recompute a subset cleanly without poisoning v1)
fg branch                                   # list named branches (fg branch -d exp/v2 to delete)
fg log --branch main -n 20                  # inspect commit/run history
fg status pipeline.trun                     # in-sync / stale / not-run status
fg explain pipeline.trun::clips             # why a target will recompute
fg sql pipeline.trun "SELECT m._id, m.clean, e.clean FROM \"main\".clips m JOIN \"exp/v2\".clips e ON m._id = e._id"
fg sql "SELECT name, run_id, kind FROM fg.refs ORDER BY name"
fg sql "SELECT name, kind, rows FROM fg.tables ORDER BY name LIMIT 50"
fg sql "SELECT op, avg(worker_s) AS s, max(peak_ram_bytes)/1e6 AS ram_mb, max(peak_vram_bytes)/1e6 AS vram_mb FROM fg.calls GROUP BY op"
fg table append|upsert|delete pipeline.trun::cases ...   # mutate from_store(...) root tables
fg pin <run_id> [--project <name>]          # protect a run snapshot from GC
fg unpin <run_id> [--project <name>]        # release a pinned run snapshot
fg store gc --older-than 7d --dry-run --budget 30s --max-bytes 1GB  # garbage-collect unpinned store data
fg codegen --all                            # regenerate typed Python stubs from .tlane types
fg export pipeline.trun --out ./bundle      # portable self-contained bundle
```

1. **Orient**: `fg check` + `fg status` (or `fg sql` on `fg.tables` / `fg.ops WHERE current`).
2. **Edit**: Minimal inputs, narrow dataclasses, SQL for joins/aggregations, `.trun` for placement/batching.
3. **Verify**: `fg check`, `fg fmt --check`, `fg run`, and inspect `fg.errors` if any rows fail.

For concrete **Bad vs Good** examples, see [`references/patterns.md`](references/patterns.md); for CPU & GPU op performance (batching, ≥30% GPU utilization, lean VRAM, low startup, explicit precision, zero downloads), see [`references/performance.md`](references/performance.md).
For deep-dive guides, see `references/` ([`patterns.md`](references/patterns.md), [`performance.md`](references/performance.md), [`sql.md`](references/sql.md), [`debug.md`](references/debug.md), [`slow.md`](references/slow.md), [`training.md`](references/training.md), [`review.md`](references/review.md)).
