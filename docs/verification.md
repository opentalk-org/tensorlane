# Verification and reference workloads

See [acceptance criteria](requirements.md#verification) for required coverage, [performance budgets](requirements.md#performance), and [50B-row scale targets](requirements.md#scale-verification).

## Workspace, editor and Workbench checks

Run the [workspace checks](../scripts/verify.sh) from the checkout root with a fresh directory under `target/`:

```sh
mkdir -p target
TL_EVIDENCE="$(mktemp -d "$PWD/target/checks.XXXXXXXX")" bash scripts/verify.sh
```

Record the revision, local changes, commands, environment, failures, and skips with the run. Run editor, Workbench, Python SDK, and speed checks separately:

```sh
npm test --prefix editors/tree-sitter-tlane
python3 editors/tests/protocol.py target/debug/tl
npm test --prefix editors/vscode
node ui/tests/grammar.js
node ui/tests/actions.js
TL_BIN="$PWD/target/debug/tl" sdks/python/.venv/bin/python -m pytest -q sdks/python/tests/test_sdk.py
TL_SPEED_OUT=target/speed/candidate.jsonl uv run --python 3.13 --script benches/speed/reference.py -q
```

## Reference pipelines (50 finite workloads)

Use the [finite workloads](../pipelines/reference/) to exercise semantics with small inputs. Full workload acceptance requires running the scenarios below at the [specified scales](requirements.md#scale-verification).

### TTS benchmark preview

Preview the [TTS benchmark](../pipelines/tts-benchmark/README.md) before downloading model weights (checks selection and dependencies only):

```sh
cargo build --locked -p tl
target/debug/tl --locked check
target/debug/tl --json --locked plan comparison
cargo test --locked -p tl --test tts_benchmark
```

### Finite workload suite

Prepare a [worker](cli.md#walkthrough), then run the isolated projects and repeat after restart:

```sh
export TL_BIN="$PWD/target/debug/tl"
export TL_WORKER_PYTHON="$worker/bin/python"
"$TL_WORKER_PYTHON" crates/tl/tests/host/workloads.py speech corpus training retrieval state compute ops residual
```

| Workloads | Fixture | Target scenarios |
| --- | --- | --- |
| 1 | [TTS](../pipelines/tts-benchmark/README.md) | Voice assignment, synthesis and comparison |
| 2–8 | [Speech](../pipelines/reference/speech.tlane) | TTS training, ASR training, Speaker diarization, Turn detection / turn head training, Real-time voice assistant, Audio enhancement and source separation, Multilingual speech translation |
| 9–16 | [Corpus](../pipelines/reference/corpus.tlane) | UltraData — Hugging Face, YouTube, OpenASR, websites, Dynamic recursive web crawler, Common Crawl processing, Global dataset deduplication, Dataset version comparison, Human annotation platform, Database change-data capture, Multimodal dataset construction |
| 17–27 | [Training](../pipelines/reference/training.tlane) | LLM supervised fine-tuning, DPO training, GRPO training, Knowledge distillation, Active learning, Synthetic dataset generation, Hyperparameter optimization, Model merging and evaluation, Online learning, Multimodal model training, Distributed LLM serving |
| 28–32 | [Retrieval](../pipelines/reference/retrieval.tlane) | Multi-agent coding benchmark, RAG with incremental indexing, Knowledge graph construction, Search engine, Large-scale embedding clustering |
| 33–38 | [State](../pipelines/reference/state.tlane) | Distributed RL environments, Multiplayer game simulation, Trading backtester, Video surveillance analytics, IoT anomaly detection, External API enrichment |
| 39–43 | [Compute](../pipelines/reference/compute.tlane) | Distributed rendering, Monte Carlo simulation, PageRank and iterative graph algorithms, Bayesian optimization, Large-scale media transcoding |
| 44–50 | [Operations](../pipelines/reference/ops.tlane) | CI/CD build graph, Distributed test runner, Financial SQL reconciliation, Large feature DAG with hundreds of operations, Distributed checkpoint recovery, Worker failure and resource exhaustion, Concurrent jobs and cancellation |

### Test scenarios

Run each applicable scenario against the [storage model](storage.md) and [performance gates](requirements.md#python-parity). Compare edited and recovered results with a clean run, including order, identities, port counts, and branch outcome.

| Workloads | What to exercise |
| --- | --- |
| All | Cold run, full hit, code change, append, update, delete, single-cell edit, index loss, replay, resource limits and concurrent runs |
| TTS, ASR and media | Change a label without reading audio. Replace one clip, reuse duplicate content, pass blob handles through and measure the first downstream iterator item. |
| Collection, annotation and RAG | Pin remote versions, change a projected field, move a key, delete a parent and refresh one expanded child. Verify scoped origin credentials and rollback. |
| Training and RL | Record sampled policies, independent iterator cursors, RNG, optimizer and actor state. Crash between checkpoint and publication. Check a changed loop stop. |
| SQL and reconciliation | Compare incremental joins and one-sided cogroups with clean results. Exercise duplicate matches and an overlay outside the base statistics. |
| Recovery and concurrency | Block an upload, cancel one subscriber, lose a peer, race a pin against GC and restore a verified export on a clean host. |
