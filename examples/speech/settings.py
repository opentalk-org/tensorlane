"""Editable values only. Pipeline ops receive them as plain arguments, so they enter cache keys."""

CONFIG = dict(
    queries=["long interviews", "audiobooks"],
    youtube_snapshot="2026-10-12",
    wikipedia_revision="20231101",
    language="en",
    sample_rate=24_000,
    video_min_score=0.75,
    min_part_seconds=3.0,
    max_part_seconds=20.0,
    min_mos=3.8,
    max_disagreement=0.15,
    max_hours_per_speaker=8.0,
    seed=42,
    train_fraction=0.96,
    validation_fraction=0.02,
    prompt_instruction="Reconcile hypotheses conservatively; describe style and voice.",
    g2p_learning_rate=1e-4,
    g2p_steps=50_000,
    rl_learning_rate=1e-5,
    rl_steps=20_000,
    tts_learning_rate=2e-4,
    tts_steps=200_000,
    asr_learning_rate=1e-4,
    asr_steps=100_000,
    classifier_learning_rate=1e-4,
    classifier_steps=20_000,
)

# Real backend choices. Pin Hub revisions/local artifact bytes before production:
# fieldgraph cannot see changes behind an unpinned name (docs/design.md section 4, rule 1).
# These declarations do not download models or start training.
from pathlib import Path
from library.types import Checkpoint, Model

GPU = {"device": "cuda"}   # every model below runs on a GPU worker

MODELS = dict(
    parakeet=Model("nemo", "nvidia/parakeet-tdt-0.6b-v2", config=GPU),
    diarizer=Model("pyannote", "pyannote/speaker-diarization-community-1", config=GPU),
    asr_a=Model("faster-whisper", "large-v3", config=GPU),
    asr_b=Model("transformers-asr", "openai/whisper-large-v3-turbo", config=GPU),
    asr_c=Model("nemo", "nvidia/parakeet-tdt-0.6b-v2", config=GPU),
    denoiser=Model("deepfilternet", Path("/path/to/DeepFilterNet3"), config=GPU),
    mos=Model("nisqa", Path("/path/to/nisqa.tar"), config=GPU),
    # Starting points for the voice/style classifier training stage; the prompt classifiers
    # in the pipeline use the trained results.
    # Label names are fixed up front (a streaming trainer cannot scan for them); aliases map
    # each dataset's spelling onto them, numeric ages become decades ("34" → "30s").
    initial_style=Checkpoint(Model("prosody-classifier", "new", config=GPU | dict(
        labels={"emotion": ["neutral", "happy", "sad", "angry", "fearful", "surprised", "disgusted"]},
        aliases={"ang": "angry", "hap": "happy", "neu": "neutral", "fear": "fearful",
                 "surprise": "surprised", "disgust": "disgusted", "calm": "neutral"},
        batch_size=32, checkpoint_every=1000))),
    initial_voice=Checkpoint(Model("prosody-classifier", "new", config=GPU | dict(
        labels={"age": ["10s", "20s", "30s", "40s", "50s", "60s", "70s", "80s"],
                "gender": ["female", "male"]},
        aliases={"f": "female", "m": "male", "woman": "female", "man": "male",
                 "teens": "10s", "twenties": "20s", "thirties": "30s", "fourties": "40s",
                 "forties": "40s", "fifties": "50s", "sixties": "60s", "seventies": "70s",
                 "eighties": "80s"},
        speaker_buckets=1024, batch_size=32, checkpoint_every=1000))),
    llm=Model("transformers-chat", "Qwen/Qwen2.5-0.5B-Instruct", config=GPU),
    aligner=Model("transformers-phoneme-ctc", "facebook/wav2vec2-lv-60-espeak-cv-ft", config=GPU),
    initial_g2p=Checkpoint(Model("transformers-g2p", "google/byt5-small", config=GPU)),
    initial_tts=Checkpoint(Model("reference-tts", "new", config=GPU)),
    initial_asr=Checkpoint(Model("whisper-training", "openai/whisper-tiny", config=GPU)),
)

HF_DATASETS = [
    # *_column = None when the dataset lacks it; rows without an emotion or voice label are
    # dropped from classifier training ("drop unlabeled").
    dict(dataset="org/xyz", revision="commit-xyz", split="train",
         audio_column="audio", text_column="text", speaker_column="speaker_id",
         emotion_column="emotion", age_column="age", gender_column="gender"),
    dict(dataset="org/abc", revision="commit-abc", split="train",
         audio_column="recording", text_column="transcription", speaker_column="speaker",
         emotion_column="emotion_label", age_column=None, gender_column="sex"),
    dict(dataset="org/another", revision="commit-another", split="train",
         audio_column="audio", text_column=None, speaker_column=None,
         emotion_column=None, age_column=None, gender_column=None),
]
