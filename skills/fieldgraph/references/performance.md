# High-Performance Ops in Fieldgraph (CPU & GPU)

Every Fieldgraph op must be **batched, low-startup, memory-lean, offline-reproducible, deterministic, and reusable**. Measure hardware utilization — never guess, and never trade RAM/VRAM or cold startup time for marginal steady-state gains.

---

## 1. Universal Rules (All Ops — CPU & GPU) — NON-NEGOTIABLE

1. **ALWAYS BATCH FOR REAL (`list[T] -> list[U]`) — FAKE `for ... in zip(...)` BATCHING IS STRICTLY FORBIDDEN.**
   - **NEVER** accept `list[T]` and loop 1 row at a time over a PyTorch / ONNX / MLX neural network. That is fake batching and an immediate rejection.
   - **NO EXCUSES ABOUT UPSTREAM WRAPPERS:** Third-party convenience APIs (`KPipeline.__call__`, `TTS.synthesize`, `AukInfer.generate`, etc.) almost always wrap `batch=1` around neural modules that already accept `(B, ...)` tensors. You **MUST** read the underlying model's `forward()` source and implement real tensor batching (length-sorted, padded, masked, `pack_padded_sequence` for BiLSTMs, per-row `torch.Generator` noise, unpadded output slicing).
   - Expose batched signatures and tune batch size / cost caps in `.trun` (`tune my_op(batch = Batch(max_items = 32, max_cost = 8000, cost = "text_length"))`). Never hardcode chunk loops (`ROWS = 16`) inside Python.
   - Sort or bucket variable-length inputs inside `__call__` to minimize padding waste, then restore original order on return.
2. **Zero hidden downloads, zero hardcoded `HF_URI` in Python ops, zero out-of-band manual work — everything lives in the graph.**
   - **NEVER** put `HF_URI`, `HF_FILES`, `MODEL_ID`, or repo URLs as constants inside Python op files — URIs belong strictly in `.tlane` via `asset("hf://...")`.
   - **NEVER** call `snapshot_download(...)`, `hf_hub_download(...)`, `git clone`, `nltk.download`, or `urllib` inside an inference op's `__init__` or `__call__`. Every `from_pretrained(...)` MUST pass `local_files_only=True`, and every auxiliary model/tokenizer/codec must enter via an explicit `Path` param in `__init__`.
   - **NEVER** run manual `curl` / `wget` / `huggingface-cli download` into `~/.cache` or ad-hoc prep scripts outside Fieldgraph to work around stalls — that breaks reproducibility on other machines.
   - Instead, fetch public Hugging Face models and remote assets with the preimplemented `fieldgraph.assets.asset("hf://org/repo@<commit-sha>", files = [...])` op in `.tlane` (prefer `~=` or `=` for public HF repos so you don't duplicate multi-GB weights into your own store; use `$=` / `$~=` only when mirroring private or ephemeral URLs) and pass the resulting `model_dir: Path` into the inference op's `__init__`. If a fetch stalls, tune its retries/timeout in `.trun` — never bypass the graph.
3. **Low startup time (`__init__`) — measure total wall time (startup + compute).**
   - Load weights/tables directly to target dtype/device (`safetensors` mmap, no slow CPU fp32→bf16 copies, no warmup loops longer than the job).
   - Always log **boot time** (`__init__` + first call), **`bs=1` throughput**, **higher-batch throughputs** (e.g. `bs=4`, `bs=16`), **peak VRAM**, and **parity against the unbatched reference** for every ML op.
4. **Batch-invariant determinism & reference parity.**
   - Fieldgraph varies batch size dynamically and splits batches on OOM retry. Never use global `random.seed` / `torch.manual_seed` across a batch — use per-row RNG (`torch.Generator` or stateless `(row_seed, step)`) so each row produces identical output regardless of batch size or neighbors.
   - Verify exact numerical/token parity against the stock reference implementation after any batching or kernel rewrite.
5. **Reusable, full-feature, primitive-first interface — pass per-row media loaded, not as `/tmp` paths.**
   - Expose all genuine model/algorithm features with clean typed defaults; take primitives (`str`, `bytes`, `int`, `float`, `list[float]`) or narrow typed arrays/structs — never pipeline-specific wrapper rows.
   - **Per-row media (audio clips, images, waveforms, embeddings — KB to a few MB):** pass **loaded in memory** (`bytes` or typed array/tensor like `Audio(samples, sample_rate)`) so Arrow IPC crosses processes zero-copy with no `/tmp` leaks or write→read→decode disk round-trips.
   - **Multi-GB static assets (model checkpoints, `safetensors`, huge raw videos):** pass as **`Path`** so workers can `mmap` directly off disk without copying gigabytes through RAM/IPC.

---

## 2. CPU Op Rules

1. **Push joins, filters, grouping, and aggregations into DataFusion SQL** — never `array_agg` whole tables into Python just to compute means, counts, or joins.
2. **Vectorize over batches — avoid row-by-row Python loops.**
   - Use vectorized NumPy / SciPy / PyArrow / Polars / C/Rust extensions over the whole batch instead of pure-Python `for` loops.
3. **Never spawn a subprocess per row.**
   - Calling `ffmpeg`, `espeak`, or external CLIs per row destroys throughput. Use in-process native libraries (`soundfile`, `av`, `pyarrow`, CFFI) or a persistent worker process.
4. **Don't oversubscribe CPU threads.**
   - Scale across cores with Fieldgraph's `.trun` `worker(count = N)` processes instead of spawning unbounded internal `ThreadPoolExecutor`s or mutating global `torch.set_num_threads(...)` / `OMP_NUM_THREADS` inside ops.
5. **Keep CPU pre/post-processing off GPU critical paths.**
   - Once GPU inference is fast, single-threaded tokenization, media decoding, or serialization dominates wall time — parallelize CPU prep or split it into a separate CPU op in `.tlane`.

---

## 3. GPU Op Rules

1. **Target ≥30% hardware utilization (HBM bandwidth or FLOPs) — measure it.**
   - **Memory-bandwidth-bound (autoregressive decode, small-batch matmuls):**
     `bw_util = (active_weight_bytes + kv_cache_bytes_read) / (step_time_s * gpu_peak_bw_bytes_s)`
   - **Compute-bound (prefill, diffusion/flow DiT, encoders, conv nets):**
     `flops_util = (2 * params_or_macs * batch * seq) / (step_time_s * gpu_peak_tflops)`
   - If < 30%, profile first — almost always caused by batch=1, per-step `.item()`/`.cpu()` syncs, recomputing shared prefixes, or fp32 weight casts.
2. **VRAM efficiency — never trade VRAM for speed.**
   - Always run under `torch.inference_mode()`.
   - Keep weights natively in `bf16`/`fp16` or 8-bit — never hold duplicate fp32 + bf16 copies.
   - Keep large lookup-only tables (e.g. text embeddings) on CPU when they don't bottleneck step time (up to 3× less VRAM at 1.0× speed).
   - Never over-allocate static KV caches for worst-case `(max_batch × max_seq)` — use paged KV caches or allocate to active batch size, and bound/CPU-offload inactive prefix caches on `self`.
3. **Explicit `precision` support in `__init__` (never silent quantization).**
   - Expose `precision: Literal["bf16", "fp16", "fp8", "int8", "int4", "fp32"] = "bf16"` in `__init__` so precision enters the cell cache key (`bf16` and `int8` runs never collide). Default to native lossless/near-lossless precision; per-component mixed precision is fine when deterministic and tied to `precision`.
4. **Watch out for startup-heavy optimizations (`torch.compile`, CUDA graphs).**
   - `torch.compile` and CUDA graph capture can add 30–120s of cold boot and trigger hidden recompiles on varying lengths.
   - Exhaust **zero-startup-cost wins first** (true batching, on-GPU decode/stop-rules, shared prefix prefill, native `bf16`/8-bit, SDPA/FlashAttention, small Triton kernels).
   - Only enable `torch.compile` / CUDA graphs (`compile_step: bool = False` by default) when steady-state gain beats startup cost, `TORCHINDUCTOR_CACHE_DIR` / `TRITON_CACHE_DIR` is persisted across restarts, and shapes are bounded (`dynamic=True` or ≤4 power-of-two buckets).
5. **OOM-safe state cleanup & per-row step caps.**
   - Never swallow `torch.cuda.OutOfMemoryError` (Fieldgraph auto-splits and retries); reset active slot/KV state in `finally:` so retried half-batches start clean.
   - Cap each row's max generation steps proportionally to input length and release finished slots immediately so one runaway row cannot stall a batch or exhaust KV VRAM.
6. **ONNX ops: GPU-first with automatic CPU fallback.**
   - In the file's PEP 723 `# /// script` header, depend on `onnxruntime-gpu` and set `[tool.uv]` `exclude-dependencies = ["onnxruntime"]` so transitive deps cannot pull CPU-only `onnxruntime`.
   - Call `onnxruntime.preload_dlls(cuda=True, cudnn=True)` before creating sessions and pass `providers=["CUDAExecutionProvider", "CPUExecutionProvider"]`.

---

## 4. GPU Optimization Ladder (Highest ROI First)

Stop as soon as utilization & latency hit target — avoid fragile async/stream complexity unless proven by profiling:

| Priority | Technique | Typical Gain | Startup Cost |
|---|---|---|---|
| **1. Keep loops on GPU (zero CPU syncs)** | Sampling, masks, delay patterns, KV indexing, and stop rules on GPU tensors (no per-step `.item()`/`.cpu()`). | **5–17×** | Zero |
| **2. True / continuous batching** | Batch active rows; admit new requests into finished slots so long rows don't stall short ones. | **4–10×** | Zero |
| **3. Shared prefix / prompt prefill** | Prefill shared conditioning/system prompts once per unique key on `self` (CPU-offload inactive entries). | **2–5×** | Zero |
| **4. Native dtype & 8-bit weights** | Native `bf16`/`fp16` weights (no per-step fp32 cast); 8-bit weight-only (Triton split-K) for small-batch decode. | **1.3–1.6×** | Zero–Low |
| **5. Fused attention / Triton kernels** | SDPA / FlashAttention, or fused shared-prefix + per-row KV attention kernel. | **1.2–1.6×** | Low |
| **6. `torch.compile` / bucketed CUDA graphs** | Only when launch-bound with persisted cache & bounded shapes. | **1.1–1.9×** | **High** |
| **7. Paged KV cache** | Removes fixed max-length caps and eliminates wasted KV VRAM across mixed lengths. | **VRAM + ∞ len** | Zero |

*Reference benchmark (autoregressive sequence model):* stock batched 7× realtime → **117×** (continuous batching + shared prefix + on-GPU decode/stop) → **149×** (`torch.compile`) → **230×** (fused Triton shared-prefix attention) → **286×** (192 slots) → **294×** (paged KV cache); 8-bit weights + CPU text embeddings cut VRAM **22–26 GB → 7.5 GB** at the same speed.

---

## 5. Clean High-Performance Op Template

```python
from pathlib import Path
from typing import Literal
import torch


class FastBatchOp:
    """Reusable, batched, offline-reproducible GPU op (zero downloads, zero @cache)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp8", "int8", "fp32"] = "bf16",
        compile_step: bool = False,
    ) -> None:
        self.device = torch.device("cuda")
        self.precision = precision
        self.model = load_weights_direct(model_dir, checkpoint, self.device, precision)
        self._prefix_cache: dict[str, torch.Tensor] = {}  # bounded, CPU-offloaded when inactive
        self.step = torch.compile(self.model.step, dynamic=True) if compile_step else self.model.step

    def __call__(
        self,
        inputs: list[str],
        conditioning: list[Path | None],
        seed: list[int],
        temperature: float = 0.7,
    ) -> list[bytes]:
        with torch.inference_mode():
            try:
                # 1. Reuse shared conditioning/prefix features once per unique key.
                # 2. Run batched/continuous-batched loop on GPU with per-row RNG & step caps.
                # 3. Post-process/decode in a single batched pass.
                ...
            finally:
                self.model.reset_active_slots()  # OOM-safe cleanup for automatic half-batch retry
```
