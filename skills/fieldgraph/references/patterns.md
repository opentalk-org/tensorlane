# Fieldgraph Patterns: Bad vs Good

Concrete examples of the patterns that separate fast, cache-stable, strictly typed, reusable Fieldgraph pipelines from fragile ones.

---

## 1. Primitive-First Op Boundaries & Minimal Inputs vs Pipeline-Specific Row Containers

Every column passed into an op enters its cache key, and taking pipeline-specific container rows (`TakeRow`, `GeneratedAudio`, whole tables) couples unrelated ops together so other projects cannot reuse them.

### Bad (whole-row dumping & pipeline-specific container input)
```python
def score_quality(row: TakeRow) -> float:  # coupled to one pipeline's row container!
    return run_model(row.generated_audio.wav_bytes, row.prompt_text)
```

```tlane
let prepared = sql`SELECT * FROM ${requests}`
let clips = {
    from prepared
    audio $= synthesize(prepared)   // depends on all 20 columns!
}
```

### Good (primitive-first parameters & minimal columns only)
```python
def score_quality(payload: bytes, reference_text: str) -> float:
    return run_model(payload, reference_text)
```

```tlane
let clips = {
    from sql`
        SELECT _id, text, language, seed, voice_id
        FROM ${requests}
    `
    audio $= synthesize(clips.text, clips.language, clips.seed, clips.voice_id)
}
```

Prefer primitives (`Path`, `bytes`, `str`, `int`, `float`, `list[float]`) at op boundaries. Only use a narrow `@dataclass(frozen=True)` or `TypedDict` when a domain struct genuinely groups tightly coupled fields that the op reads together.

---

## 2. Strict Typing vs `dict` / `Any` / `total=False` & Runtime Shims

`fg check` rejects bare `dict`, `list[dict]`, `Iterator[dict]`, `Any`, and `object` in op signatures. Using `TypedDict(..., total=False)` or runtime `_row()` / `_dict()` shims hides schema bugs until runtime.

### Bad (untyped dicts & compat shims)
```python
from typing import Any, TypedDict

class ClipMeta(TypedDict, total=False):
    text: str
    speaker: str

def _as_dict(row: Any) -> dict[str, Any]:
    return row if isinstance(row, dict) else vars(row)

def score(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"wer": compute_wer(_as_dict(r).get("text", ""))} for r in rows]
```

### Good (explicit frozen dataclasses, no shims)
```python
from dataclasses import dataclass

@dataclass(frozen=True)
class WerScore:
    wer: float
    substitutions: int
    ref_words: int | None  # explicitly nullable when optional

def score(ref_text: list[str], hyp_text: list[str]) -> list[WerScore]:
    return [compute_wer(r, h) for r, h in zip(ref_text, hyp_text, strict=True)]
```

---

## 3. Narrow Per-Op Dataclasses vs God-Structs

Packing 50+ optional fields into one `ScoreRow` forces every downstream consumer to depend on every metric and obscures which op produced which column.

### Bad (50+ optional fields in one struct)
```python
@dataclass(frozen=True)
class ScoreRow:
    utmos: float | None = None
    wer: float | None = None
    cer: float | None = None
    snr_db: float | None = None
    pitch_mean: float | None = None
    # ... 50 more optional fields
```

### Good (one narrow dataclass per op, composed as columns)
```python
@dataclass(frozen=True)
class MosScore:
    utmos: float

@dataclass(frozen=True)
class AsrMetrics:
    transcript: str
    wer: float
    cer: float

@dataclass(frozen=True)
class AcousticMetrics:
    snr_db: float
    pitch_mean: float
```

```tlane
let scored = {
    from clips
    mos      $= predict_mos(clips.audio)
    asr      $= transcribe_and_wer(clips.audio, clips.text)
    acoustic $= measure_acoustics(clips.audio)
}
```

---

## 4. Deterministic Outputs vs Wall-Clock / `/tmp` Leaks

Cached op outputs feed downstream cache keys. Putting wall-clock timings, timestamps, random UUIDs, or `/tmp` paths into an output struct breaks cache hits on every rerun and leaks temporary files.

### Bad (non-deterministic timing + `/tmp` path leak)
```python
@dataclass(frozen=True)
class GeneratedAudio:
    wav_path: str       # tempfile.mkdtemp(...) path — different every run & breaks on remote workers
    elapsed_s: float    # wall-clock time — poisons every downstream cache key!
    created_at: str     # timestamp — non-deterministic
```

### Good (deterministic bytes/Blob; timing comes from `fg.calls`)
```python
@dataclass(frozen=True)
class GeneratedAudio:
    audio_wav: bytes    # or Path written inside the op's scratch dir and returned as Blob
    sample_rate: int
    duration_s: float   # deterministic function of sample count / sample_rate
```

Read execution timing from `fg.calls.worker_s` via `fg sql`, never by embedding `time.perf_counter()` into table data.

---

## 5. Relational Tables & SQL Aggregations vs Dict/JSON Columns & `array_agg`

Stuffing lookup maps into a JSON/dict column or pulling whole structs into Python with `array_agg` bypasses SQL pushdown, bloats memory, and invalidates caches unnecessarily.

### Bad (dict blob column + `array_agg` whole structs into Python)
```tlane
// Bad: carrying a lookup map on every row
// paired_audio: dict[str, PairedAudio]

// Bad: aggregating whole structs into Python just to compute means/counts
let raw_summary = sql`
    SELECT model, array_agg(scored) AS all_rows
    FROM ${scored}
    GROUP BY model
`
let summary = {
    from raw_summary
    stats $= compute_means_in_python(raw_summary.all_rows)
}
```

### Good (normalized relational join + SQL aggregation)
```tlane
let paired = sql`
    SELECT
        c._id,
        c.model,
        c.speaker,
        c.audio AS candidate_audio,
        r.audio AS reference_audio
    FROM ${clips} c
    INNER JOIN ${reference_clips} r
        ON c.speaker = r.speaker AND c.case_id = r.case_id
`

let model_summary $= sql`
    SELECT
        model,
        speaker,
        AVG(mos.utmos) AS mean_utmos,
        AVG(asr.wer) AS mean_wer,
        COUNT(*) FILTER (WHERE asr.wer < 0.15) AS passed,
        COUNT(*) AS total
    FROM ${scored}
    GROUP BY model, speaker
`
```

Only `array_agg` specific scalar or vector columns when Python genuinely needs a custom statistical test or clustering pass that SQL cannot express.

---

## 6. Named `fg.toml` Sources & Reusable `.tlane` Library `fn` Modules vs `../` Imports & Copy-Paste

Relative `../` Python imports are rejected by `fg check`, and mixing reusable subgraphs with project-specific table wiring prevents other repos from importing them. Separate reusable `.tlane` library `fn` modules from project-specific `inputs.tlane`/`pipeline.tlane` wiring.

### Bad (rejected `../` import + copy-pasted, project-coupled files)
```tlane
// adapters/kokoro.tlane (repeated per variant, hardcoded to global `requests`)
from python("../../pkg/adapters/kokoro.py") import synth
let kokoro = {
    from sql`SELECT * FROM ${requests} WHERE adapter = 'kokoro'`
    audio $= synth(kokoro.text)
}
```

### Good (`fg.toml` named source + reusable `.tlane` library `fn` module)
```toml
# fg.toml (in any downstream project)
[sources]
eval_lib = "github:org/eval-lib@<sha>"   # or "./eval_lib" during local dev
```

```tlane
// eval_lib/scoring.tlane — reusable library module (no hardcoded project tables)
from python("eval_lib:metrics.py") import QualityScorer, Embedder

op quality_scorer = QualityScorer()
op embedder = Embedder()

fn score_items(items) {
    let scored = {
        from items
        quality $= quality_scorer(items.payload)
        vec     ~= embedder(items.payload)
    }
    return scored
}
```

```tlane
// pipeline.tlane — project-specific wiring calling the library fn
import ./inputs.tlane
import eval_lib:scoring.tlane

let valid_items = sql`
    SELECT _id, payload, label
    FROM ${raw_items}
    WHERE payload IS NOT NULL
`
let scored $= score_items(valid_items)
```

---

## 7. Stateful `op` Classes with Typed `__init__` Defaults vs Global `@cache` Singletons & Hardcoded Constants

Module-level `@functools.cache` / `@lru_cache` singletons pin GPU VRAM across the process lifetime, hide initialization state from worker lifecycle management, and break clean worker recycling. Hardcoding model IDs, revisions, or batch sizes (`ROWS = 16`) as module constants prevents callers from overriding them in `.tlane`/`.trun`.

### Bad (global `@cache` singleton + hardcoded module config/batch constants)
```python
from functools import cache

MODEL_ID = "org/model-v1"
BATCH_ROWS = 16

@cache
def _load_model():
    return HeavyGpuModel.from_pretrained(MODEL_ID).to("cuda")

def embed(payloads: list[bytes]) -> list[Embedding]:
    out = []
    for i in range(0, len(payloads), BATCH_ROWS):
        out.extend(_load_model().encode(payloads[i : i + BATCH_ROWS]))
    return out
```

### Good (stateful class with typed `__init__` defaults; batch size in `.trun`)
```python
class PayloadEmbedder:
    def __init__(
        self,
        model_id: str = "org/model-v1",
        revision: str = "main",
    ) -> None:
        self.model = HeavyGpuModel.from_pretrained(model_id, revision=revision).to("cuda")

    def __call__(self, payloads: list[bytes]) -> list[Embedding]:
        return [Embedding(vec=v) for v in self.model.encode(payloads)]
```

```tlane
from python("pkg:embed.py") import PayloadEmbedder

op embed = PayloadEmbedder(model_id = "org/model-v1", revision = "main")
```

```trun
tune embed(batch = Batch(max_items = 16, wait = 100ms))
```

Fieldgraph instantiates `PayloadEmbedder` once per worker process, manages VRAM lifecycle, and controls batching via `.trun`.

---

## 8. Pure Data Outputs, SQL Filtering & Raising Exceptions vs `status`/`error` Wrapper Structs

Returned values are cached as valid results forever. Embedding `status`/`reason`/`error` in every output dataclass or catching exceptions to return error sentinels poisons the cache and hides failures from `fg.errors` and automatic retries.

### Bad (wrapper `status`+`error` struct & swallowed exceptions)
```python
@dataclass(frozen=True)
class InferenceResult:
    text: str
    status: str        # anti-pattern: wrapper status/error fields
    error: str | None

def transcribe(payload: bytes | None) -> InferenceResult:
    if payload is None:
        return InferenceResult(text="", status="skipped", error="missing payload")
    try:
        return InferenceResult(text=call_api(payload), status="ok", error=None)
    except Exception as exc:
        return InferenceResult(text="", status="error", error=str(exc))  # cached forever!
```

### Good (filter invalid rows in SQL, pure data output, let real failures raise)
```python
@dataclass(frozen=True)
class Transcript:
    text: str

def transcribe(payload: bytes) -> Transcript:
    return Transcript(text=call_api(payload))
```

```tlane
let valid_inputs = sql`
    SELECT _id, payload
    FROM ${raw_inputs}
    WHERE payload IS NOT NULL
`
let transcripts = {
    from valid_inputs
    result $= transcribe(valid_inputs.payload)
}
```

Configure retries and timeouts in `.trun` (`tune transcribe(retries = 3, timeout = 60s)`). Failed rows are retried automatically, recorded in `fg.errors` with tracebacks, never cached, and automatically recomputed on the next run.

---

## 9. Merging Duplicate GPU Model Passes

Running the same heavy model twice in separate ops (e.g., Whisper once for transcript and again for word timestamps, or WavLM once for speaker embedding and again for prosody features) doubles GPU time and VRAM pressure.

### Bad (two separate passes of the same GPU model)
```tlane
let analyzed = {
    from clips
    transcript $= whisper_transcribe(clips.audio)
    alignment  $= whisper_word_timestamps(clips.audio)   // loads & runs Whisper twice!
}
```

### Good (one GPU pass returning the union of needed outputs)
```python
@dataclass(frozen=True)
class WhisperOutput:
    transcript: str
    word_timestamps: list[WordSpan]
    language_prob: float
```

```tlane
let analyzed = {
    from clips
    asr $= whisper_analyze(clips.audio)   // single forward pass
}
```

Only split into two ops when they use **different models**, have **different update cadences**, or have **different input subsets** (so one can stay cached while the other iterates).

---

## 10. Proper Tier Selection (`=`, `~=`, `$=`, `$~=`)

Choosing the right tier avoids both unnecessary disk I/O (persisting trivial intermediates) and wasted recomputation or repeated object-store downloads.

| Tier | Syntax | Persistence | Use when |
|---|---|---|---|
| **Ephemeral** | `=` | RAM only, recomputed each run | Cheap SQL projections, filters, intermediate joins, or scratch columns you never query directly |
| **Cached** | `~=` | Per-cell cache when reached by a downstream target | Expensive intermediate ops whose results should cache-hit across runs, but don't need to be a top-level target |
| **Stored** | `$=` | Project store + per-cell cache + top-level target | Final metrics, summaries, transcripts, and tables you query with `fg sql` or target in `run` |
| **DiskCached** | `$~=` | Stored + cached + local worker NVMe cache | Large media/audio/video/embedding blobs read repeatedly across workers or runs (especially on S3/R2) |

### Bad (everything `$=` or large audio left `$=` on remote object storage)
```tlane
let filtered $= sql`SELECT _id, text FROM ${requests} WHERE active`   // trivial filter stored needlessly
let clips = {
    from filtered
    audio $= synthesize(filtered.text)   // 50 GB of WAVs re-fetched from R2 by every downstream GPU op
}
```

### Good (tier matched to cost and size)
```tlane
let filtered = sql`SELECT _id, text FROM ${requests} WHERE active`    // Ephemeral (=): cheap SQL filter
let clips = {
    from filtered
    audio $~= synthesize(filtered.text)                                // DiskCached ($~=): NVMe-cached audio blobs
    mos   ~= predict_mos(clips.audio)                                  // Cached (~=): cached intermediate score
}
let summary $= sql`                                                    // Stored ($=): top-level queryable target
    SELECT AVG(mos.utmos) AS mean_utmos FROM ${clips}
`
```

### Overriding storage tiers per environment in `.trun`
Use `storage target(cache = ..., disk = ...)` in `.trun` to override per-target caching (`cache`) and disk persistence / local NVMe caching (`disk`) across environments (e.g. local dev vs S3/R2 prod) without editing `.tlane` or invalidating op keys:
```trun
storage clips.audio(cache = true, disk = true)     // pin hot blobs to local worker NVMe on S3/R2
storage clips.mos(cache = true, disk = false)      // keep cached only without persisting a table
```

---

## 11. Pinned PEP 723 `# /// script` Dependencies vs Runtime `sys.path` / `git checkout` Hacks

Mutating `sys.path` or `sys.modules` at runtime or running `git clone`/`git checkout` inside an op breaks reproducibility, hides dependencies from op-key hashing, and fails on isolated remote workers.

### Bad (runtime `sys.path` & `git checkout` hack inside op code)
```python
import sys

def run_vendor_model(payload: bytes) -> float:
    repo = ensure_git_checkout("https://github.com/org/vendor-lib", rev="abc123")
    sys.path.insert(0, str(repo))
    import vendor_lib
    return vendor_lib.score(payload)
```

### Good (pinned dependency in the file's PEP 723 `# /// script` header)
```python
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "vendor-lib @ git+https://github.com/org/vendor-lib.git@abc123",
# ]
# ///
import vendor_lib

class VendorScorer:
    def __init__(self, checkpoint: str = "org/vendor-v1") -> None:
        self.model = vendor_lib.load(checkpoint)

    def __call__(self, payload: bytes) -> float:
        return float(self.model.score(payload))
```
