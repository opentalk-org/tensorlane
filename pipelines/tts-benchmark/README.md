# TTS benchmark

The [graph](graph/) compares English and Polish speech on [34 shared prompts](data/prompts.jsonl).
Each take has a unique combination of variant, prompt and seed. The leaderboard groups takes by provider, revision, language and synthesis mode.

## Outputs

This pipeline belongs to the repository's [Tensorlane project](../../tl.toml). The six presets select different parts of the same graph.

| Preset | Output |
| --- | --- |
| [coverage](graph/inputs.tlane) | Provider coverage and the reason each ineligible variant was excluded |
| [audio](graph/synthesis.tlane) | Generated WAVs with their take keys |
| [accuracy](graph/accuracy.tlane) | Corpus WER and CER from Parakeet transcripts, with planned and scored counts |
| [quality](graph/leaderboard.tlane) | Rankings for complete verified entries and individual takes flagged for review |
| [comparison](graph/report.tlane) | Quality, latency, throughput and RTF by hardware, precision and batch size |
| [listening](graph/listening.tlane) | Elo ratings from accepted votes, separated by language, mode and dimension |

Run these commands from the repository root. Use the [worker setup](../../docs/cli.md#planning-and-runs) before running a preset. Start with `coverage` and inspect the exclusions before requesting synthesis.

```bash
cargo build --locked -p tl
target/debug/tl fmt --check
target/debug/tl check --locked --deny-warnings
target/debug/tl plan comparison --locked --store ./pipelines/tts-benchmark/.tensorlane/store
target/debug/tl run coverage --locked --store ./pipelines/tts-benchmark/.tensorlane/store
```

Use `tl check --codegen` after editing record declarations and `tl check --update-lock` after changing dependencies. The repository owns [generated records](../../ops/_types.py) and [dependency pins](../../tl.lock).

The [isolated runner](../../old/tl/tests/host/tts.py) exercises the presets with an ineligible variant and separately checks English prompt selection. It does not load model weights. The quality graph uses `espeak` to phonemize references independently of voice eligibility. A worker searches only its own environment’s `bin` for this tool. Install a link there to a trusted executable in the runtime’s allowed paths. On a Nix installation with `espeak` on your shell path, use the following before starting a host.

```bash
ln -s "$(readlink -f "$(command -v espeak)")" "$worker/bin/espeak"
export TL_BIN="$PWD/target/debug/tl"
export TL_WORKER_PYTHON="$worker/bin/python"
"$TL_WORKER_PYTHON" crates/tl/tests/host/tts.py
```

For released Amy synthesis, add `--amy "$SANO_WEIGHTS/amy-en-1p46m"` to the runner command. The worker needs the pinned NumPy and sanoTTS packages. The local SDK streams a large directory as a [file attachment](../../docs/cli.md#sdk). Keep scratch space for both the client and the host to spool it. This mode checks 17 generated WAV measurements, sample rate and a cached repeat. It does not evaluate ASR or quality networks.

Add `--heart "$SANO_WEIGHTS/heartnano"` alongside `--amy` to synthesize both seeds for all 17 English prompts using Heart-Nano. The runner submits one fixture ballot for two available takes and another for a missing take. It checks that only the valid ballot changes the two ratings and that a repeat reuses the audio. These ballots test the listening pipeline and convey no listening preference.

Use `--score path/to/held-out-amy.wav` alongside `--amy` for end-to-end accuracy, quality and comparison. Supply clear speech from the same speaker, at least a few seconds long. The runner checks coverage of the planned clips, finite error rates and quality scores, missing timings, cached repeats and transcript reuse after a rubric edit.

For isolated scoring, install the pinned analysis checkpoints in `$worker/share/speech-scoring`. Run the full speech integration test below with a fresh, private home directory outside the worker environment to populate the caches. Copy the two digest-named JDC and NISQA files from `.cache/speech-scoring/` into the worker scoring directory. Copy just the public model data in `.cache/huggingface/hub/` into its `hub/` subdirectory, retaining relative links between snapshots and blobs. Keep credentials, private models and other files outside the worker environment. The [checkpoint reader](models/speech/analysis/assets.py) uses these installed model files offline and checks the JDC and NISQA digests before each load.

## Inputs and scoring

- [variants](graph/inputs.tlane) assigns a model revision, weights, language, speaker and voice or conditioning recording to each variant. Cloning needs a separate target recording. The graph compares recording content and keeps the target out of synthesis.
- [corrections](graph/accuracy.tlane) changes the expected transcript by prompt ID. The original prompt still drives synthesis. WER divides total word edits by total reference words.
- [measurements](graph/performance.tlane) accepts one timing sample per dispatch. RTF is total wall time divided by total generated audio duration. Only single-item dispatches count toward latency. Missing measurements remain null.
- [votes](graph/listening.tlane) identifies both takes by prompt, variant and seed. A similarity vote requires the same speaker and held-out recording on both sides.

The [catalog](data/providers.jsonl) lists 82 providers. Nine are enabled in [synthesis](graph/synthesis.tlane). The 43 candidates and 30 blocked providers remain visible in coverage. Check mixed-length inference, seed isolation, permutation, singleton parity and uncached reference encoding with released weights before enabling a provider.

## Reuse a model

[models/](models/) contains the Python inference and scoring implementations. Only [benchmark/](benchmark/) imports the project records to assemble take metadata, match speakers and rate ballots. Another graph can import the same typed operations directly, as [accuracy](graph/accuracy.tlane) does.

```tlane
from "pipelines/tts-benchmark/models/speech/analysis/transcript.py" import Parakeet

external recordings: { key id: str, audio: bytes }
op asr = Parakeet(device = "cpu", batch_seconds = 300)
let transcripts = recordings extend {
  (text, tokens, starts, ends) = asr(recordings.audio, @batch<=32)
}
```

For direct Python use, install the benchmark environment with `uv sync --locked --project pipelines/tts-benchmark`. The workspace installs the reusable `models` package. Its standalone distribution lets other pipelines choose their own inference dependencies.

```python
from pathlib import Path
from models.speech.analysis.transcript import Parakeet

asr = Parakeet(device="cpu")
results = asr.predict([Path("one.wav"), Path("two.wav")])
```

## Tests

```bash
bench=pipelines/tts-benchmark
cargo test --locked -p tl --test tts_benchmark
uv run --locked --project "$bench" python -m unittest discover -s "$bench/tests" -t .
uv run --locked --project sdks/python --extra worker python -m unittest pipelines.tts-benchmark.tests.test_worker.WorkerWeights
```

The Rust test checks compiler dependencies and the effects of batch width, revision and model edits. Python tests use DataFusion for SQL fixtures and exercise inference with installed checkpoints. Set `SANO_WEIGHTS` to a directory containing `amy-en-1p46m` and `heartnano`, then set `FULL_SPEECH=1` to test all ten scoring networks. Inflect, Piper and Supertonic read `INFLECT_WEIGHTS`, `PIPER_WEIGHTS` and `SUPERTONIC_WEIGHTS` respectively.

Kokoro and MOSS have separate inline dependency locks under [models/speech/tts/](models/speech/tts/). In their respective environments, run the `ReleasedKokoro` and `ReleasedMoss` unittest classes with `KOKORO_WEIGHTS` and `MOSS_WEIGHTS`. MOSS cloning also uses sanoTTS to produce reference audio.
