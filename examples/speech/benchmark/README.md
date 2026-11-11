# TTS benchmark

The benchmark accepts a model, a synthesis callback, and voice references. It runs generation and separate cached Fieldgraph scoring operations, returns JSON, and renders a guided listening review. Model loading and model-specific generation stay in the callback.

```python
from examples.speech.benchmark import load_voices, run_benchmark, render_benchmark

voices = load_voices("voices.json")

def synth(model, request):
    return model.generate(
        text=request.text,
        language=request.language,
        reference_audio=request.voice.reference_audio,
        reference_text=request.voice.reference_text,
        seed=request.seed,
    )  # WAV path, Audio(samples, sample_rate), or (samples, sample_rate)

result = run_benchmark(model, synth, voices=voices, output_dir="run")
render_benchmark(result, "review")
```

Adapt only the callback to each model's API. Use `name` and an immutable `revision` to identify checkpoints. Reuse `output_dir` to reuse cached results. A callback receives one active reference clip; the benchmark expands references and seeds automatically. Voices generate only their declared languages.

## Voice inputs

A selection-page export or this manifest works with `load_voices`:

```json
{
  "voices": [
    {
      "id": "agent-pl",
      "name": "Agent",
      "language": "pl",
      "references": [
        {"id": "a", "audio": "references/a.wav", "text": "Dzień dobry. W czym mogę pomóc?"},
        {"id": "b", "audio": "references/b.wav", "text": "Proszę zaczekać, sprawdzę pańskie zgłoszenie."}
      ]
    }
  ]
}
```

Each voice needs at least two distinct recordings with transcripts. Relative paths resolve against the manifest. Python callers can construct `Voice(..., references=(Reference(...), Reference(...)))` directly. The default uses all cases and two seeds per reference. Thirteen voices with two references each produce four generations per case and voice.

## Fieldgraph pipeline

Requests use literal columns (`text`, `language`, `seed`, `speaker`, `reference_audio`, `reference_text`, and conditioning fields). Operators receive those columns directly; no request JSON column is stored or parsed.

One project holds every model in two stored tables:

- `requests`: what each model is asked to speak, one row per take, and the voices' reference recordings as rows with `model = 'references'`. A run adds its model's rows; the rows of other models stay.
- `clips`: one row per request with its audio as `value` and every score. Each model's synthesis op writes its rows straight into `clips`, reading its requests through an unstored view `<model>_requests`; the reference recordings enter the same way. A run computes its own model's rows; the other models' rows stay as they are. Every node below is defined once on `clips` and runs for the rows of every model.

Checkpoints of one model share its synthesis op. `run_benchmark(spec, synthesize, name="ming", checkpoints={"ming-base": Checkpoint(lang="en"), "ming-current": Checkpoint()})` names rows of the `mv_checkpoints` table by id. The view `ming_requests` joins each request to its checkpoint row, and the op reads the row's `blob` as the weights file. Adding a checkpoint adds requests and generates only those. The column `model` holds the model's name, or the checkpoint's id; decisions, summaries and the comparison group by it.

Two kinds of nodes run on `clips`:

- **Model nodes** (`models.py`) run one model or external tool and store its raw output. They compare and threshold nothing.

  | Column | Model or tool | Stored output |
  | --- | --- | --- |
  | `phonemes` | eSpeak | the sentence's phones and each word's phones per accent |
  | `signal` | JDC (StyleTTS2), RMS, silence split | pitch and energy per 12.5 ms, non-silent intervals |
  | `transcript` | Parakeet TDT | text and tokens with timestamps |
  | `speaker_embeddings` | WeSpeaker | embeddings of the clip, of its 3 s windows and of the reference |
  | `utmos` | UTMOSv2 | the predicted MOS |
  | `event_scores` | AST AudioSet | each vocal label's score per 4 s window |
  | `nisqa` | NISQA | the five quality dimensions |
  | `phoneme_posteriors` | wav2vec2 CTC | log-probabilities per frame, as a blob |

- **Logic nodes** (`metrics.py`, `pronunciation.py`, `criteria.py`) compute every metric and decision from those outputs: `acoustic`, `asr` (normalization, WER, CER, word marks, pauses, speaking rate), `voice`, `events`, `artifacts`, `pesq`, `features`, `pronunciation`, and the calibration and criteria below.

A changed rule recomputes its logic node and what reads it. No model runs again: the per-cell cache returns every stored output.

- `clips.value` is the audio: the reference recording as a typed blob, or what the caller's synthesis function made, called once per uncached request.
- `clips.features` derives local tempo, aligned text errors, marked-ending pitch range, and spectral balance.
- `voice_calibration` groups the reference rows by voice; `thresholds` stores typed reference baselines and criterion ranges. All models share it.
- `repeats.consistency` measures minimum identity similarity across references and seeds for the same model, voice and text.
- `decisions.criteria` joins each take's measurements with the reference thresholds and repeat similarity. Each criterion stores its value, allowed range, failure decision, applicability, and provenance.
- `voice_results.summary` aggregates criteria and core metrics per model and voice.
- `model_comparison` is a SQL view: per model and language, the takes generated, mean WER, CER, UTMOS, similarity and speaking rate, and the checks passed. WER and CER average every take: one take counts at most 1.0, and a take whose generation failed counts 1.0. UTMOS, similarity and speaking rate average the takes with audio. A take whose generation failed counts every applicable check as not passed; one that reached the model's generation limit also fails the not-stopping check. The page's comparison table and model switch read it.

`python -m examples.speech.benchmark.render one/results.json two/results.json --output site` renders one page per model under `site/<model>/`, each with the current comparison.

Changing the speaker encoder does not invalidate the transcript or UTMOS. Scores and decisions are native Fieldgraph structs; exported JSON and HTML read those rows.

```python
import fieldgraph as fg
p = fg.project("tts-benchmark", store="run/store")
rows = p.sql("SELECT _id, criteria FROM decisions").to_pylist()
```

## Decisions and review

The header contains model and voice selectors and Voices / Review / Summary navigation. Lists, checks and text use pages that fit the viewport without scrolling. Review shows both takes and the reference, with mel spectrograms above waveforms, draggable segment selection and play/stop/loop controls. Summary is a read-only list that scrolls: one row per criterion with the flagged entries of the selected voice, which open Review. With All voices selected, each row lists the voices with flagged entries, which open that voice's Summary. Voice and model changes retain the current text case, including its PL/EN counterpart. Each check starts at its automatic verdict; a check without one starts unanswered. Browser storage keeps only the answers the reviewer chose or cleared. Export writes every answer and, in `review_answer_sources`, whether it is `reviewer` or `automatic`.

Listening questions describe the desired behavior: **Yes passes (green), No fails (red)**. Each check is preselected with its automatic verdict, and entries remain unreviewed until confirmed with Next. Stored criterion flags retain their original meaning: true indicates a problem. A confirmed failed hard gate disqualifies the voice in that evaluation. Every check of a generated take has an automatic verdict: it fails on measured evidence of its problem and passes otherwise, and its basis says when the check does not apply to the text or when nothing could be measured. A take whose generation failed has no verdicts. Automatic ranking places voices with hard failures last, then uses the fraction of applicable criteria passed, including missing checks in the denominator. An automatic suggestion never creates a human approval. Model budget exhaustion should raise `GenerationLimitError`; callback deadlines should raise `TimeoutError`, which remain explicit failure rows.

The page starts with per-voice automatic ranks and editable manual ranks. Review shows both reference recordings, the generated sample, another generation for comparison, and all yes/no checks together. It advances through each sample and then the next voice. The results page compares automatic values and decisions against human decisions in one table, filtered by voice and sample. Reviews, notes, and manual ranks persist in browser storage, keyed by the actual generated audio. JSON export includes human verdicts per voice and for the checkpoint. Failed generations can be skipped and remain pending.

Automatic criteria are **screening proxies**, not validated perceptual judgments. The WER/CER check fails when WER exceeds 0.08 or CER exceeds 0.04, excluding confirmed looping. Pronunciation uses acoustic phoneme evidence from the pinned multilingual XLSR checkpoint, independently of the Parakeet transcript. Pitch variation and marked-ending F0 range cannot establish appropriate emotion or question intonation. Human listening confirms these categories.

Pace-change and repeat-consistency verdicts use reference-derived thresholds that have not been calibrated against listening. Speech above 18 phonemes/s is too fast; speech below 65% of the reference rate is too slow.

`clips.pronunciation` is computed from the stored phoneme posteriors. Parakeet timestamps locate word windows; phonetic CTC paths find the expected sounds within those windows. English accepts eSpeak US and UK variants; Polish uses eSpeak Polish. Each word records its acoustic margin, detected and expected phones, confidence, timestamp, and overlap with a transcript substitution. Missing words, shared numeric timestamps, unsupported phones, and insufficient evidence remain unresolved. Words shorter than three phonemes are not evaluated.

`pronunciation_calibration` derives separate PL/EN thresholds from reference words: the first percentile minus 0.5, capped at -2 log units per phone, with at least 30 words. Candidates also require acoustic confidence of 0.65. These thresholds need human validation; they do not establish accent correctness. A candidate sharing a word with a failed WER/CER check remains visible but adds no second pronunciation penalty. An acoustic candidate on a different word remains a separate finding. Raw WER/CER are never changed. Unresolved words keep an otherwise unflagged pronunciation check pending.

Thresholds use the supplied recordings with explicit operational margins and floor values. Two clips are a small calibration sample. Reference transcripts should be independently checked; reusing ASR-generated transcripts can bias the reference WER baseline. Large WER alone is not looping: the loop rule also requires repeated trigrams and excess generated words. Excess duration has a separate reference-rate check; generation deadline failures are retained.

## Corpus

The PL/EN corpus contains 17 independent call-center texts with paired translations. Numbers, dates and symbols are written as words. It includes one, two and three words; two and three sentences; independent texts near fifty, two hundred fifty and five hundred characters; numbers and dates; commas, ellipsis and mixed punctuation; uppercase words; and three expressive scenarios (joy, sadness, anger).

## Measurements and workers

`Evaluation` selects the scoring device and worker. Local CPU is the default. `Evaluation(device="cuda")` requires local CUDA; a Fieldgraph cluster uses native workers with `worker_env` pointing to a locked uv environment. The benchmark never rents GPUs. On a cluster the model nodes run on the GPU worker and the logic nodes on a CPU `analysis` worker. PESQ is unavailable without a matching codec/aligned reference.

Runtime and connection errors propagate to Fieldgraph's retries and are never cached as generated audio. Validation errors, `GenerationLimitError`, and callback `TimeoutError` are recorded as generation failures.

For models using another runtime, set `generation_env` to its locked uv environment. Fieldgraph places synthesis and metrics in separate worker processes, each reserving half a GPU. Audio8 uses `examples/speech/models/audio8_env` for MLX generation and `examples/speech/benchmark/worker_env` for PyTorch scoring.

Voice similarity uses WeSpeaker ResNet34-LM pinned to `f0c48c298fd835726c27956a5d617bad7115627e`. UTMOS and ASR revisions are pinned in the environment and `Evaluation`. A requested CUDA worker fails if its GPU provider is unavailable.

The callable API and graph wiring are in `run.py`, model nodes in `models.py`, metrics in `metrics.py` and `pronunciation.py`, calibrated decisions in `criteria.py`, voice loading in `voices.py`, and guided HTML export in `render.py` and `report/`. Checkpoint implementations live in [models](../models/). Fieldgraph owns worker processes, transport, environments, and retries.

## Validation

```sh
PYTHONPATH=. examples/speech/benchmark/.venv/bin/python -m unittest discover -s examples/speech/benchmark/tests -v
```

`tests/review.cjs` exercises the guided page in Chromium with Playwright, including no-scroll pagination, default answers, confirmation, saved-review migration, export and selected-segment audio looping. `python -m examples.speech.benchmark.diagram run/results.json` exports the native diagram of an actual benchmark job. It does not register dummy jobs.
