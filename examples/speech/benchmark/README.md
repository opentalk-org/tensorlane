# TTS benchmark

The benchmark runs checkpoints: rows of the Fieldgraph table `mv_checkpoints`, named by id. It generates their takes, scores them in separate cached Fieldgraph operations, returns JSON, and renders a guided listening review.

```python
from examples.speech.benchmark import load_voices, run_benchmark, render_benchmark

voices = load_voices("voices.json")
result = run_benchmark(["ming-base", "ming-current"], voices=voices, output_dir="run")
render_benchmark(result, "review")
```

A checkpoint row's `name` picks its adapter, and its `blob` is the weights file the adapter loads; a row without a `blob` runs the adapter's published revision. An adapter is an `Adapter(synthesize, spec, env, languages, revision)`: `synthesize(spec, request)` returns a WAV path, `Audio(samples, sample_rate)` or `(samples, sample_rate)`, and a `synthesize.batch(spec, requests)` runs takes together. `adapters=` maps names to adapters; without it the benchmark uses [`examples/speech/models/adapters.py`](../models/adapters.py). `lang=` narrows the adapter's languages for the named checkpoints. Reuse `output_dir` to reuse cached results. A take gets one active reference clip; the benchmark expands references and seeds. Voices generate only their declared languages.

A take has one of two modes:

- `clone`: the model speaks in the voice of a reference recording. Every adapter that clones speaks every voice of `voices=`, or the voices whose ids its `clones` names.
- `built-in`: the model speaks in one of the voices its authors ship. The request carries the voice's `parameters` as `voice.parameters`, and the voice's recording, when it has one, as the reference.

The `Adapter` of [`examples/speech/models/adapters.py`](../models/adapters.py) adds two fields that say which modes a model has: `clones` (default true) and `voices`, its built-in voices per language (default none). A model with `clones=False` gets no take with a reference voice; one with `clones=frozenset({<voice id>, ...})` gets takes with those reference voices only (ElevenLabs: every voice but the private `recordings-main`, which is not uploaded to the service, and one the service refuses to clone without the speaker's verification). A model with both gets takes in both modes.

A built-in voice is a `BuiltIn(name, parameters, recording, text)`, or a name, which stands for `BuiltIn(name)`:

- `parameters` defaults to `{"voice": name}`: the model's name for a fixed voice. A voice the model makes from a description declares the description as a parameter.
- `recording` is the file name of a clip the model's authors ship, for a model that speaks from a reference. `text` is its transcript, or None for a model that clones from audio alone. The recordings are not in the repository: `run_benchmark(..., built_in_recordings=<directory>)` names the directory that holds them. The table `voices` holds every adapter's voices, so a run fails before it writes anything when the directory lacks a recording any adapter declares.

```python
Adapter(synthesize, spec, languages=("en",), voices={"en": (
    "af_heart",
    BuiltIn("narrator", parameters={"voice": "A calm, low male voice."}),
    BuiltIn("prompt-1", recording="prompt-1.wav", text="The transcript of the clip."),
)})
```

`voices.parameters` is one struct column, and a take's cache key covers it. A parameter key that the stored voices lack, or the loss of one they have, changes that struct in every row with parameters, and their stored takes would be generated again. `run_benchmark` fails instead: it names the declared and the stored keys. A store whose voices have the parameter `voice` takes a description under that key.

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

One project holds every checkpoint. Its inputs are five tables:

- `mv_checkpoints`: the checkpoints, as metrics-viewer writes them.
- `models`: the ids of the checkpoints to benchmark, each with its languages. A run adds the ids it names; the others stay.
- `cases`: the texts.
- `voices`: the voices' reference recordings; a voice is cloned from its first. A built-in voice of every adapter is a row too: its id and `speaker` are `<adapter>:<voice name>`, its `adapter` names the adapter, and it holds the voice's `parameters`. One with a recording holds it as `audio`, with its `text` and `sha256`; the others have none. A reference voice has no `adapter`.
- `adapters`: the adapters by name, whether each `clones`, and the reference voices it names as `cloned` (NULL: all of them).

The view `requests` is one SQL statement over them: a row per benchmarked checkpoint, case in its languages, voice that speaks the case's language, and repeat, with literal columns (`text`, `language`, `seed`, `speaker`, `reference_audio`, `reference_text`, conditioning fields), the checkpoint's `blob` as `weights`, and the take's `mode`. A reference voice joins the checkpoints whose adapter clones it; a built-in voice joins the checkpoints of its adapter. A take's id is `<checkpoint>+<case>+<speaker>+<repeat>` in both modes. It is not stored.

`clips` holds one row per request with its audio as `value` and every score. Each adapter's synthesis op writes its rows straight into `clips`, reading `requests` through a filter on the adapter's name (`<adapter>_requests`); the reference recordings enter the same way from `voices`, with `model = 'references'`. Checkpoints with one adapter share its op. A run computes the rows of the adapters it names; the other rows stay as they are. The column `model` holds the checkpoint's id; decisions, summaries and the comparison group by it. Every node below is defined once on `clips` and runs for the rows of every checkpoint.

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
- `language_calibration` groups the reference rows by language; `thresholds` is the language baseline: the same baselines and ranges, measured on every reference recording of the language where a voice's are measured on its first.
- `repeats.consistency` measures minimum identity similarity across references and seeds for the same model, voice and text.
- `contours.consensus` is the pitch contour the models give one text in one voice: per half-word, the median over the models of each model's median over its takes. Fewer than 8 models give none.
- `own_references.similarity` gives a built-in voice without a recording a reference: the checkpoint's own take of that voice with the first seed on the text `<language>:two_sentences:neutral`. The view holds one row per take and pairs every other take of such a voice with that take; the op `own_reference_similarity` stores the cosine of their two WeSpeaker embeddings, which `clips.voice` holds. The reference take, the takes of the other voices and the takes of a store without that text have no pair and no value.
- `decisions.criteria` joins each take's measurements with the reference thresholds, repeat similarity and the models' contour. A take is judged against its voice's thresholds; a voice without reference recordings, as every built-in voice is, is judged against its language baseline, and the basis of each of its checks says so. Each criterion stores its value, allowed range, failure decision, applicability, and provenance.
- `voice_results.summary` aggregates criteria and core metrics per model and voice.
- `model_comparison` is a SQL view: per model, language and mode, the takes generated, mean WER, CER, UTMOS, similarity and speaking rate, the score, the broken takes, the checks passed, and per check the takes it failed out of those it judged. A take is broken when it failed to generate, did not stop, is below a cosine of 0.25 to its reference (another voice), above a WER of 0.3 (other words) or below a UTMOSv2 of 1.5 (unintelligible); `broken` counts them. The three limits are set by hand. The `score` is one number per row: the mean of its takes' scores. A broken take scores 0, whatever else is right in it; another take scores the share it passes of the checks that judged it and apply in both modes (every check but the speaker check). So a model that is right most of the time and sometimes breaks loses a whole take for each break. WER and CER average every take: one take counts at most 1.0, and a take whose generation failed counts 1.0. UTMOS, similarity and speaking rate average the takes with audio. A take's similarity is the cosine to its reference recording; for a built-in voice without a recording it is the cosine to the voice's own reference take. A take whose generation failed counts every applicable check as not passed; one that reached the model's generation limit also fails the not-stopping check. `voice_comparison` is the same view per model, language, mode and voice. The page's two comparison tables and its model switch read them.

`python -m examples.speech.benchmark.render one/results.json two/results.json --output site` renders one page per model under `site/<model>/`, each with the current comparison.

Changing the speaker encoder does not invalidate the transcript or UTMOS. Scores and decisions are native Fieldgraph structs; exported JSON and HTML read those rows.

```python
import fieldgraph as fg
p = fg.project("tts-benchmark", store="run/store")
rows = p.sql("SELECT _id, criteria FROM decisions").to_pylist()
```

## Decisions and review

The header contains model and voice switchers and Voices / Review / Summary navigation. A switcher shows the current name and opens a list with a search field; models are listed by name. The Voices view scrolls: it holds every voice's card and, below them, the comparison of every model. Below the cards come two tables, one row per model, language and mode and one per model, language, mode and voice: the mode, WER, CER, UTMOS, similarity, speaking rate, the score, the broken takes, the share of checks passed, and under each check's question the share of takes that pass it. A click on a column heading sorts a table by that column, a second click reverses it; the language buttons filter both. Above the models table, Cloning / Built-in voices / Both shows the rows of one mode or of both in both tables, and Languages merged shows one row per model and mode: counts are summed, WER and CER are weighted by takes, UTMOS, similarity and speaking rate by generated takes, and the score by takes; a language filter leaves nothing to merge and disables it. A model's name in the models table opens that model's page, as the model switch does. A model's name in the models-and-voices table opens that model's Review with the row's voice at its first entry. A model without a page is plain text. In Review, entries, checks and the ASR transcripts use pages that fit the viewport without scrolling; the expected text is shown whole. Review shows the shared player (the expected text, below it the mel spectrogram above the waveform), then both takes and the reference, each with its ASR transcript (its words are aligned to the audio: a click plays one, and playback marks the current one), draggable segment selection and play/stop/loop controls. A built-in voice with a recording shows it as a reference voice shows its own. One without shows its own reference take under "Reference: this voice's own take", and each take's Voice sim is its similarity to that take; when the run holds no such take the words "Built-in voice" stand in its place. Summary is a read-only list that scrolls: one row per criterion with the flagged entries of the selected voice, which open Review. With All voices selected, each row lists the voices with flagged entries, which open that voice's Summary. Voice and model changes retain the current text case, including its PL/EN counterpart. Each check starts at its automatic verdict; a check without one starts unanswered. Browser storage keeps only the answers the reviewer chose or cleared. Export writes the takes the reviewer marked and nothing else: per take its answers, whether each is `reviewer` or `automatic`, the automatic value and limits of every check, its note, and whether it was confirmed. It adds the marks stored for takes the page no longer shows (`unmatched`) and the marks made on other models' pages in the same browser (`other_pages`). The export looks every stored mark up in the file and lists any it does not find in `summary.missing`.

Listening questions describe the desired behavior: **Yes passes (green), No fails (red)**. Each check is preselected with its automatic verdict, and entries remain unreviewed until confirmed with Next. Stored criterion flags retain their original meaning: true indicates a problem. A confirmed failed hard gate disqualifies the voice in that evaluation. Every check that applies to a generated take's text has an automatic verdict: it fails on measured evidence of its problem and passes otherwise, and its basis says when nothing could be measured. A check that does not apply to the take (the question check on a text without a question or exclamation, the pause check on a text without a comma or period, the intonation check on a text under six words, the pronunciation check on a text whose words all have fewer than three phonemes, the speaker check on a built-in voice) has no verdict: the page shows it as not applicable and asks no answer for it, and no count, percentage or ranking includes it. A take whose generation failed has no verdicts. Automatic ranking places voices with hard failures last, then uses the fraction of applicable criteria passed, including missing checks in the denominator. The speaker check does not apply to a built-in voice with a recording or with its own reference take either: its similarity is reported, and no threshold is calibrated for these voices. An automatic suggestion never creates a human approval. Model budget exhaustion should raise `GenerationLimitError`; callback deadlines should raise `TimeoutError`, which remain explicit failure rows.

The page starts with per-voice automatic ranks and editable manual ranks. Review shows both reference recordings, the generated sample, another generation for comparison, and all yes/no checks together. It advances through each sample and then the next voice. The results page compares automatic values and decisions against human decisions in one table, filtered by voice and sample. Reviews, notes, and manual ranks persist in browser storage, keyed by the actual generated audio. The export also holds the human verdict per voice and for the checkpoint. Failed generations can be skipped and remain pending.

Automatic criteria are **screening proxies**, not validated perceptual judgments. The WER/CER check fails when WER exceeds 0.08 or CER exceeds 0.04, excluding confirmed looping. Pronunciation uses acoustic phoneme evidence from the pinned multilingual XLSR checkpoint, independently of the Parakeet transcript. The intonation check compares pitch contours: it finds a flat take and one whose melody belongs to no reading of its text the models agree on, and it cannot establish appropriate emotion. A marked ending's F0 range cannot establish question intonation. Human listening confirms these categories.

The thresholds below were set from the distributions of 7,004 takes of 27 models; they have not been calibrated against listening.

| Check | A take is flagged when |
| --- | --- |
| Wrong speaker | its WeSpeaker cosine to the reference is below 0.45, the lowest tenth of those takes |
| Unjustified tempo changes | its local speech-rate p90/p10 exceeds 1.75 |
| Bad speed | it speaks under 10 or over 18 phonemes per second |
| Muffled / broken / noisy speech | its UTMOSv2 is below 2.0, or below 2.7 and 0.4 under the reference's |
| Not stopping / looping | it lasts over 2.0 times its expected duration |
| Flat or foreign intonation | its word contour spreads over less than half of its reference's, or correlates under 0.1 with the contour the models give its text in its voice. 0.1 is the median correlation of 11,322 takes of 51 models with the contour of another text; their own text's median is 0.65 |
| Inconsistent generations | two takes of one text and voice have a cosine below 0.67, an aligned intonation RMS over 4.2 semitones (each the worst tenth), a rate ratio over 1.25 or a local rate ratio over 1.5 |

`clips.pronunciation` is computed from the stored phoneme posteriors. Parakeet timestamps locate word windows; phonetic CTC paths find the expected sounds within those windows. English accepts eSpeak US and UK variants; Polish uses eSpeak Polish. Each word records its acoustic margin, detected and expected phones, confidence, timestamp, and overlap with a transcript substitution. Missing words, shared numeric timestamps, unsupported phones, and insufficient evidence remain unresolved. A phone eSpeak marks palatalized that the recognizer writes plain (Polish `ɲʲ`) is scored as the plain one. Words shorter than three phonemes are not evaluated: they are neither scored nor unresolved.

`pronunciation_calibration` derives separate PL/EN thresholds from reference words: the first percentile minus 0.5, capped at -2 log units per phone, with at least 30 words. Candidates also require acoustic confidence of 0.65. These thresholds need human validation; they do not establish accent correctness. A candidate sharing a word with a failed WER/CER check remains visible but adds no second pronunciation penalty. An acoustic candidate on a different word remains a separate finding. Raw WER/CER are never changed. An unflagged take passes on its scored words when they outnumber its unresolved ones; otherwise nothing is measured, and its basis says so.

Thresholds use the supplied recordings with explicit operational margins and floor values. Two clips are a small calibration sample. Reference transcripts should be independently checked; reusing ASR-generated transcripts can bias the reference WER baseline. Large WER alone is not looping: the loop rule also requires repeated trigrams and excess generated words. Excess duration has a separate reference-rate check; generation deadline failures are retained.

## Corpus

The PL/EN corpus contains 17 independent call-center texts with paired translations. Numbers, dates and symbols are written as words. Parakeet writes many of them back in digits, so the `asr` node reads each numeral of a transcript as the spoken form the text has at that place: a cardinal, an ordinal, a year, an amount of money, a time written `8:05`, `8.05` or `805`, leading zeros (`05`), thousands split by a space or a comma (`8 462`), and a numeral glued to a word (`ósmej05`). A numeral with another value stays an error, and so does a number word spelled out wrongly. In Polish transcripts `v` counts as `w` (`dva`). It includes one, two and three words; two and three sentences; independent texts near fifty, two hundred fifty and five hundred characters; numbers and dates; commas, ellipsis and mixed punctuation; uppercase words; and three expressive scenarios (joy, sadness, anger).

## Measurements and workers

`Evaluation` selects the scoring device and worker. Local CPU is the default. `Evaluation(device="cuda")` requires local CUDA; a Fieldgraph cluster uses native workers with `worker_env` pointing to a locked uv environment. The benchmark never rents GPUs. On a cluster the model nodes run on the GPU worker and the logic nodes on a CPU `analysis` worker. PESQ is unavailable without a matching codec/aligned reference.

Runtime and connection errors propagate to Fieldgraph's retries and are never cached as generated audio. Validation errors, `GenerationLimitError`, and callback `TimeoutError` are recorded as generation failures.

An adapter with an `env` generates in a worker process of that locked uv environment; scoring runs in its own processes, and the processes share the GPU equally. Audio8 uses `examples/speech/models/audio8_env` for MLX generation and `examples/speech/benchmark/worker_env` for PyTorch scoring.

Voice similarity uses WeSpeaker ResNet34-LM pinned to `f0c48c298fd835726c27956a5d617bad7115627e`. UTMOS and ASR revisions are pinned in the environment and `Evaluation`. A requested CUDA worker fails if its GPU provider is unavailable.

The callable API and graph wiring are in `run.py`, model nodes in `models.py`, metrics in `metrics.py` and `pronunciation.py`, calibrated decisions in `criteria.py`, voice loading in `voices.py`, and guided HTML export in `render.py` and `report/`. Checkpoint implementations live in [models](../models/). Fieldgraph owns worker processes, transport, environments, and retries.

## Validation

```sh
PYTHONPATH=. examples/speech/benchmark/.venv/bin/python -m unittest discover -s examples/speech/benchmark/tests -v
```

`tests/review.cjs` exercises the guided page in Chromium with Playwright, including the scrolling Voices view, no-scroll pagination in Review, default answers, confirmation, saved-review migration, export and selected-segment audio looping. `python -m examples.speech.benchmark.diagram run/results.json` exports the native diagram of an actual benchmark job. It does not register dummy jobs.
