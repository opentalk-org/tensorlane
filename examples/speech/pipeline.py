"""Full speech pipeline against the API in docs/api/fieldgraph.pyi / docs/design.md.
tests/test_speech.py runs it in test mode with CPU stand-ins for the models.

Every box of the speech pipeline graph is marked with a [box] comment carrying its exact
name.
Shapes come from signatures: return = column, yield = new rows, Iterable param = stream in.
Stages are @fg.graph nodes. p.run runs exactly the stage outputs/ops you list and the steps
of their stage they read; listed ones stream into each other, unlisted ones are read as
committed when the job starts.
"""
import dataclasses
import sys

import fieldgraph as fg

from library import asr, audio, g2p, prompts, quality, sources, training
from library.types import Checkpoint
from settings import CONFIG as C, HF_DATASETS, MODELS as M

p = fg.project("speech", store="/data/speech")
lang = C["language"]


# ── ops: plain library code wrapped once ────────────────────────────────────────
SPLIT = dict(seed=C["seed"], train_fraction=C["train_fraction"],
             validation_fraction=C["validation_fraction"])   # one split rule for every dataset
by_seconds = fg.Batch(max_items=32, max_cost=240, cost=lambda audio: audio.duration)

search = fg.op(sources.search, key=None)
channel_videos = fg.op(sources.channel_videos)
rate_video = fg.op(quality.rate_video)
download = fg.op(sources.youtube_audio)
hf_rows = fg.op(sources.hf_rows)                       # raw HF rows: every column, audio as a file
hf_common = fg.op(sources.hf_recording)                # raw row → Recording + extra source data
hf_emotions = fg.op(sources.hf_emotions, key=None)     # raw row → 0 or 1 labeled example
wikipedia = fg.op(sources.wikipedia)
normalize = fg.op(audio.normalize)
parakeet = fg.op(asr.Transcriber, name="parakeet", batch=by_seconds,
                 init=dict(model=M["parakeet"], language=lang))
diarize = fg.op(audio.Diarizer, init=dict(model=M["diarizer"]), batch=by_seconds)
cut = fg.op(audio.cut)
asr_1 = fg.op(asr.Transcriber, name="asr_1", init=dict(model=M["asr_a"], language=lang), batch=by_seconds)
asr_2 = fg.op(asr.Transcriber, name="asr_2", init=dict(model=M["asr_b"], language=lang), batch=by_seconds)
asr_3 = fg.op(asr.Transcriber, name="asr_3", init=dict(model=M["asr_c"], language=lang), batch=by_seconds)
disagreement = fg.op(asr.disagreement)
denoise = fg.op(audio.Denoiser, init=dict(model=M["denoiser"]), batch=by_seconds)
mos = fg.op(quality.MOS, init=dict(model=M["mos"]), batch=by_seconds)
prosody = fg.op(audio.prosody)                         # F0 and other audio features
llm = fg.op(prompts.Processor, batch=fg.Batch(max_items=16),
            init=dict(model=M["llm"], instruction=C["prompt_instruction"], seed=C["seed"]))
speaker_budget = fg.op(training.speaker_budget, stream=["rows"], by="budget_key", resume="used")
assign_split = fg.op(training.assign_split)
preprocess = fg.op(g2p.preprocess)
espeak = fg.op(g2p.espeak)
asr_features = fg.op(asr.features, batch=fg.Batch(max_items=64))
fresh_optimizer = fg.op(dataclasses.replace)
# Library trainers leave streams unannotated: stream= marks them. Each `for` over one is a
# new pass, so fit() can loop over examples and re-read validation at every checkpoint.
train_voice = fg.op(quality.train_voice, stream=["examples"], resume="initial_checkpoint")
train_style = fg.op(quality.train_style, stream=["examples"], resume="initial_checkpoint")
train_g2p = fg.op(g2p.train_supervised, stream=["examples"], resume="initial_checkpoint")
train_g2p_rl = fg.op(g2p.train_rl, stream=["examples"], resume="initial_checkpoint")
train_tts = fg.op(training.tts, stream=["examples", "validation"], resume="initial_checkpoint")
train_asr = fg.op(training.asr, stream=["examples", "validation"], resume="initial_checkpoint")
evaluate_tts = fg.op(training.evaluate_tts, stream=["examples"])
evaluate_asr = fg.op(training.evaluate_asr, stream=["examples"])
export_asr = fg.op(training.export_asr)


# ── workers: which processes exist, what they serve, environment and resources ──
# Several small models share one process/GPU; the LLM lives only on big-GPU hosts.
# Ops on no worker (cut, SQL helpers, quota) run on the implicit CPU `default` worker.
p.worker("io", ops=[search, channel_videos, download, hf_rows, wikipedia], cpu=1, count=32)
p.worker("nemo", ops=[parakeet, asr_3], env="envs/nemo", gpu=1, hosts="gpu")
p.worker("whisper", ops=[asr_1, asr_2], env="envs/hf", gpu=1, hosts="gpu")
p.worker("diarize", ops=[diarize], env="envs/pyannote", gpu=1, hosts="gpu")
p.worker("clean", ops=[denoise, mos, "style", "voice"], env="envs/quality", gpu=1,
         hosts="gpu")                                  # style/voice are created in process()
p.worker("llm", ops=[llm], env="envs/hf", gpu=1, memory="64GB", hosts="gpu-80gb")
p.worker("features", ops=[normalize, prosody, asr_features], cpu=4, count=8)
p.worker("phonemizer", ops=["phonemize"], env="envs/hf", gpu=1, hosts="gpu")   # created in datasets()
p.worker("classifier-train", ops=[train_voice, train_style], env="envs/quality", gpu=1,
         hosts="trainer")
p.worker("g2p-train", ops=[train_g2p, train_g2p_rl], env="envs/hf", gpu=1, hosts="trainer")
p.worker("tts-train", ops=[train_tts], gpu=1, count=8, hosts="trainer")   # count=8: one call, 8 DDP ranks
p.worker("asr-train", ops=[train_asr], env="envs/hf", gpu=1, count=8, hosts="trainer")
p.worker("eval", ops=[evaluate_tts, evaluate_asr, export_asr], env="envs/hf", gpu=1, hosts="gpu")


def hf_name(spec):
    """Table name from the dataset name, not its list position: reordering keeps every _id."""
    return "hf_" + spec["dataset"].replace("/", "_").replace("-", "_")


# ── stage 1: ingest → common audio records ─────────────────────────────────────
@fg.graph
def ingest():
    queries = p.table("yt_queries", [{"id": q, "query": q} for q in C["queries"]])
    p.table("yt_hits", search(queries.query, snapshot=C["youtube_snapshot"]))   # [box] Scrape YT search
    # DISTINCT waits for all searches; there are only a few queries, so that is quick.
    channels = p.view("yt_channels", "SELECT DISTINCT channel_id AS _id FROM yt_hits")
    videos = p.table("yt_videos", channel_videos(channels._id,
                                                 snapshot=C["youtube_snapshot"]))  # [box] Scrape YT channels
    videos["score"] = rate_video(videos.title, videos.description, videos.duration)  # [box] Rate videos
    chosen = p.view("yt_chosen", "SELECT * FROM yt_videos WHERE score >= :minimum",
                    params={"minimum": C["video_min_score"]})
    chosen["source_audio"] = download(chosen.id, chosen.revision)             # [box] Download audio from videos
    yt_audio = p.view("yt_audio", """
        SELECT _id, revision, channel_id, source_audio FROM yt_chosen
        WHERE source_audio IS NOT NULL""")                                      # [box] Download all audio
    yt_audio["audio"] = normalize(yt_audio.source_audio, sample_rate=C["sample_rate"],
                                  channels=1)                                   # [box] Process YT audio to common format
    arms = ["""SELECT 'yt:' || _id AS _id, 'youtube' AS source, revision AS source_revision,
                      channel_id AS source_group, audio, NULL AS supplied_text,
                      NULL AS supplied_speaker, NULL AS extra FROM yt_audio"""]

    raw = {}
    for spec in HF_DATASETS:
        name = hf_name(spec)
        raw[name] = p.table(name, hf_rows(dataset=spec["dataset"], revision=spec["revision"],
                                          split=spec["split"]))                # [box] Download HF audio dataset xyz / abc / N
        raw[name]["common"] = hf_common(raw[name], dataset=spec["dataset"],
                                        revision=spec["revision"], audio_column=spec["audio_column"],
                                        text_column=spec["text_column"],
                                        speaker_column=spec["speaker_column"])  # [box] Process xyz to common format; keep extra source data
        raw[name]["common_audio"] = normalize(raw[name].common.audio,
                                              sample_rate=C["sample_rate"], channels=1)
        arms.append(f"""SELECT 'hf:{spec["dataset"]}:' || _id AS _id, common.source AS source,
                               common.source_revision AS source_revision,
                               common.source_group AS source_group, common_audio AS audio,
                               common.supplied_text AS supplied_text,
                               common.supplied_speaker AS supplied_speaker,
                               common.extra AS extra FROM {name}""")
    recordings = p.view("recordings", " UNION ALL ".join(arms))                 # [box] Common audio + source data, speaker IDs, text / labels
    return {"recordings": recordings, "hf_raw": raw}


# ── stage 2: HF emotions → voice and style classifiers ──────────────────────────
@fg.graph
def train_classifiers(hf_raw):
    arms = []
    for spec in HF_DATASETS:
        name = hf_name(spec)
        p.table(f"{name}_emotions", hf_emotions(
            hf_raw[name], audio_column=spec["audio_column"],
            emotion_column=spec["emotion_column"], speaker_column=spec["speaker_column"],
            age_column=spec["age_column"], gender_column=spec["gender_column"]))  # [box] Extract emotions to common format; drop unlabeled; keep voice labels / IDs
        arms.append(f"""SELECT '{name}:' || _id AS _id, audio, emotion, speaker, age, gender
                        FROM {name}_emotions""")
    labeled = p.view("labeled_voices", " UNION ALL ".join(arms))
    labeled["features"] = prosody(labeled.audio)                              # [box] Extract F0 and other audio features
    voice = train_voice(                                                       # [box] Train voice classifier: age, gender, timbre
        examples=p.view("voice_data", """
            SELECT _id, _id AS id, features, age, gender, speaker FROM labeled_voices"""),
        initial_checkpoint=M["initial_voice"], learning_rate=C["classifier_learning_rate"],
        steps=C["classifier_steps"], seed=C["seed"])
    style = train_style(                                                       # [box] Train style classifier: F0 features, emotions
        examples=p.view("style_data", """
            SELECT _id, _id AS id, features, emotion FROM labeled_voices
            WHERE emotion IS NOT NULL"""),
        initial_checkpoint=M["initial_style"], learning_rate=C["classifier_learning_rate"],
        steps=C["classifier_steps"], seed=C["seed"])
    return {"voice": voice.result,                                             # [box] Trained voice classifier model
            "style": style.result}                                             # [box] Trained style classifier model


# ── stage 3: process recordings → parts with transcripts, quality, prompts ─────
@fg.graph
def process(rec, classifiers):
    # A table of its own over rec's rows (_id, audio, value); rec itself is not modified.
    rough = p.table("rough", parakeet(rec.audio))                             # [box] Transcribe with Parakeet
    rough["turns"] = diarize(rough.audio)                                      # [box] Diarize
    cut_parts = p.table("cut_parts", cut(rough._id, rough.audio, rough.value.words, rough.turns,
                        min_seconds=C["min_part_seconds"],
                        max_seconds=C["max_part_seconds"]))                    # [box] Cut into parts
    cut_parts["asr_1"] = asr_1(cut_parts.audio)                                # [box] Transcribe with ASR 1
    cut_parts["asr_2"] = asr_2(cut_parts.audio)                                # [box] Transcribe with ASR 2
    cut_parts["asr_3"] = asr_3(cut_parts.audio)                                # [box] Transcribe with ASR 3

    # [box] Combine 3 ASR outputs + cut audio + source metadata (a streaming join on _parent).
    parts = p.view("parts", """
        SELECT c._id, c.audio, c.speaker_id, c.start, c."end", c.duration,
               [c.asr_1.text, c.asr_2.text, c.asr_3.text] AS hypotheses,
               r.source, r.source_revision, r.source_group, r.supplied_text,
               r.supplied_speaker, r.extra,
               coalesce(r.source || ':' || r.supplied_speaker,
                        r.source || ':' || r.source_group, c.speaker_id) AS split_group
        FROM cut_parts c JOIN recordings r ON c._parent = r._id""")
    parts["disagreement"] = disagreement(parts.hypotheses, language=lang)

    parts["clean_audio"] = denoise(parts.audio)                                # [box] Clean audio with denoiser; retain transcripts / metadata
    parts["mos"] = mos(parts.clean_audio)                                      # [box] MOS score evaluator
    # The prompt classifiers load the models trained in stage 2 (init holds Values).
    style = fg.op(quality.Classifier, name="style", batch=by_seconds,
                  init=dict(model=classifiers["style"]))
    voice = fg.op(quality.Classifier, name="voice", batch=by_seconds,
                  init=dict(model=classifiers["voice"]))
    parts["style"] = style(parts.clean_audio)                                  # [box] Style prompt classifier
    parts["voice"] = voice(parts.clean_audio)                                  # [box] Voice prompt classifier
    parts["processed"] = llm(hypotheses=parts.hypotheses, style=parts.style, voice=parts.voice,
                             language=lang)                                    # [box] LLM prompt processing + transcript cleanup
    return parts


# ── stage 4: G2P (Wikipedia → supervised → RL with forced-aligner reward) ───────
@fg.graph
def train_g2p_stage(parts):
    wiki = p.table("wikipedia", wikipedia(language=lang,
                                          revision=C["wikipedia_revision"]))   # [box] Wikipedia
    wiki["text_clean"] = preprocess(wiki.text, language=lang)                  # [box] Preprocess Wikipedia
    wiki["phonemes"] = espeak(wiki.text_clean, language=lang)                  # [box] espeak-ng labeling
    base = train_g2p(                                                          # [box] Train G2P
        examples=p.view("g2p_data", "SELECT _id, _id AS id, text_clean AS text, phonemes FROM wikipedia"),
        initial_checkpoint=M["initial_g2p"],
        learning_rate=C["g2p_learning_rate"], steps=C["g2p_steps"], seed=C["seed"])
    # RL uses only train-split speakers, so no TTS/ASR test audio reaches G2P training.
    # Inside train_rl, per example: [box] Generate candidate phonemes with G2P (text from the
    # LLM cleanup) → [box] Forced aligner: cut audio + candidate phonemes → [box] Alignment
    # loss scorer → [box] RL reward: lower alignment loss gives higher reward → [box] RL
    # update G2P, which loops back to generating candidates.
    rl_rows = p.view("g2p_rl_rows", """
        SELECT _id, _id AS id, processed.transcript AS text, audio, split_group FROM parts
        WHERE disagreement <= :maximum""", params={"maximum": C["max_disagreement"]})
    rl_rows["split"] = assign_split(rl_rows.split_group, **SPLIT)    # same split as the datasets
    rl = train_g2p_rl(
        examples=p.view("g2p_rl_data", "SELECT _id, id, text, audio FROM g2p_rl_rows WHERE split = 'train'"),
        initial_checkpoint=fresh_optimizer(base.result, state=None),   # waits for the base model
        reward=M["aligner"],                          # a model spec; the aligner loads on the trainer
        learning_rate=C["rl_learning_rate"], steps=C["rl_steps"], seed=C["seed"])
    return rl.result                                                           # [box] Final G2P model


# ── stage 5: datasets (phonemize, choose subset, assemble, split, features) ─────
@fg.graph
def datasets(parts, g2p_model):
    candidates = p.view("candidates", """
        SELECT *, _id AS id FROM parts WHERE length(processed.transcript) > 0""")
    # init holds a Value: phonemization starts once the final G2P model is available.
    phonemize = fg.op(g2p.Phonemizer, name="phonemize", batch=fg.Batch(max_items=128),
                      init=dict(model=g2p_model, language=lang))
    candidates["phonemes"] = phonemize(candidates.processed.transcript)        # [box] Phonemization

    # [box] Choose subset using MOS + source metadata: a MOS/agreement filter, then a
    # streaming per-speaker/source quota routed by budget_key that yields admitted whole rows.
    eligible = p.view("eligible", """
        SELECT *, split_group AS budget_key FROM candidates
        WHERE mos >= :min_mos AND disagreement <= :max_disagreement""",
        params={"min_mos": C["min_mos"], "max_disagreement": C["max_disagreement"]})
    p.table("admitted", speaker_budget(eligible, column="budget_key",
                                       max_seconds=C["max_hours_per_speaker"] * 3600).of(dict))

    tts_all = p.view("tts_all", """
        SELECT _id, _id AS id, clean_audio AS audio, phonemes, split_group AS speaker,
               processed.style_prompt AS style_prompt, processed.voice_prompt AS voice_prompt
        FROM admitted""")                                                      # [box] TTS dataset assembly: audio, phonemes, speakers, prompts
    asr_all = p.view("asr_all", """
        SELECT _id, _id AS id, clean_audio AS audio, processed.transcript AS text,
               split_group AS speaker, source
        FROM admitted""")                                                      # [box] ASR dataset assembly: audio, cleaned text, speaker / source
    tts_all["split"] = assign_split(tts_all.speaker, **SPLIT)                 # [box] TTS train / val / test split by speaker / source
    asr_all["split"] = assign_split(asr_all.speaker, **SPLIT)                 # [box] ASR train / val / test split by speaker / source
    tts, asr_sets = {}, {}
    for split in ("train", "validation", "test"):
        tts[split] = p.view(f"tts_{split}", "SELECT * FROM tts_all WHERE split = :split",
                            params={"split": split})
        asr_sets[split] = p.view(f"asr_{split}", "SELECT * FROM asr_all WHERE split = :split",
                                 params={"split": split})
        asr_sets[split]["features"] = asr_features(asr_sets[split].audio,
                                                   model=M["initial_asr"].model)  # [box] ASR feature preparation
    return {"tts": tts, "asr": asr_sets}


# ── graph wiring ────────────────────────────────────────────────────────────────
ingested = ingest()
recordings = ingested["recordings"]
classifiers = train_classifiers(ingested["hf_raw"])
parts = process(recordings, classifiers)
g2p_model = train_g2p_stage(parts)
data = datasets(parts, g2p_model)
tts, asr_sets = data["tts"], data["asr"]

# Training: streamed rows in; metrics/checkpoints are yielded rows.
tts_model = train_tts(examples=tts["train"], validation=tts["validation"],
                      initial_checkpoint=M["initial_tts"], learning_rate=C["tts_learning_rate"],
                      steps=C["tts_steps"], seed=C["seed"])                    # [box] TTS trainer
asr_model = train_asr(examples=asr_sets["train"], validation=asr_sets["validation"],
                      initial_checkpoint=M["initial_asr"], learning_rate=C["asr_learning_rate"],
                      steps=C["asr_steps"], seed=C["seed"])                    # [box] ASR training

# Evaluation: a column on the checkpoint rows; each row is rebuilt as a Checkpoint, and the
# test stream is read in full for each row (so every checkpoint sees the same test set).
tts_ckpts = p.table("tts_checkpoints", tts_model.of(Checkpoint))
tts_ckpts["eval"] = evaluate_tts(tts_ckpts, examples=tts["test"])            # [box] TTS evaluation
asr_ckpts = p.table("asr_checkpoints", asr_model.of(Checkpoint))
asr_ckpts["eval"] = evaluate_asr(asr_ckpts, examples=asr_sets["test"])       # [box] ASR evaluation: WER / CER
# Export the checkpoint with the lowest WER; ORDER BY waits for every evaluation, as the
# graph's ASR evaluation → export edge requires.
best_asr = p.view("best_asr_checkpoint", """
    SELECT * FROM asr_checkpoints ORDER BY eval.metrics[1].value ASC LIMIT 1""")   # metrics[1] is WER
best_asr["export"] = export_asr(best_asr, format="ctranslate2")              # [box] Export ASR model


# ── not in the graph: finetune on rows the current TTS model never read ─────────
# A call id as the version means "exactly the rows that call read". tts_model is unlisted in
# that run, so its committed result is reused, not retrained; the finetune starts from its
# weights with a fresh optimizer.
def finetune_new(base_call):
    tts_new = p.view("tts_new", """
        SELECT * FROM tts_train
        WHERE _id NOT IN (SELECT _id FROM tts_train FOR VERSION AS OF :base_call)""",
        params={"base_call": base_call})
    start = fresh_optimizer(tts_model.result, state=None)   # listed with the finetune: a new Value
    return tts_new, start, train_tts(examples=tts_new, validation=tts["validation"],
                                     initial_checkpoint=start,
                                     learning_rate=C["tts_learning_rate"] / 10,
                                     steps=C["tts_steps"] // 10, seed=C["seed"])


def base_call():
    # The call that produced tts_model's checkpoints (not the newest train_tts call, which may
    # be an earlier finetune).
    return p.sql("SELECT _call FROM tts_checkpoints ORDER BY _pos DESC LIMIT 1").to_pylist()[0]["_call"]


# ── what to run: list the stages; everything unlisted is read as committed ─────
# A stage output runs the steps of its stage that it reads. The columns named on `parts`
# and on the ASR sets are read by nothing in their stage, so the runs list them.
# In "all", style/voice prompts wait for the trained classifiers and TTS rows wait for the
# final G2P model (init Values); drop classifiers or g2p_model from the list to use the
# committed ones and stream immediately.
processed = [parts.disagreement, parts.mos, parts.processed]
RUNS = {
    "all":        lambda: [recordings, *classifiers.values(), *processed, g2p_model,
                           *tts.values(), tts_model, tts_ckpts.eval,
                           *(s.features for s in asr_sets.values()), asr_model,
                           asr_ckpts.eval, best_asr, best_asr.export],
    "classifiers": lambda: [*classifiers.values()],   # stage 2 only
    # a) process only the new audio, then retrain on all of tts_train
    "new-audio":  lambda: [recordings, *processed, *tts.values(), tts_model],
    # b) and c) train on committed data only
    "train-tts":  lambda: [tts_model],
    "eval-tts":   lambda: [tts_ckpts.eval],                       # evaluate committed checkpoints
    # process new audio, then finetune the last model on the rows it never read
    "finetune-new": lambda: [recordings, *processed, *tts.values(), *finetune_new(base_call())],
}

if __name__ == "__main__":
    job = p.run(*RUNS[sys.argv[1] if len(sys.argv) > 1 else "all"]())
    job.wait()

    print(p.sql("""SELECT _id, mos, disagreement, processed.transcript FROM parts
                   WHERE mos >= 4 ORDER BY mos DESC LIMIT 20""").to_pandas())
    print(p.sql("SELECT step, eval.metrics FROM asr_checkpoints ORDER BY step").to_pandas())
    print(p.sql("SELECT inputs FROM fg.jobs WHERE id = ?", [job.id]).to_pylist())  # what it read
    print(p.sql("SELECT _job, _call, _cursor FROM parts WHERE _id = ?", ["<part id>"]).to_pylist())
