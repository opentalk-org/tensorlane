# Speech models

This directory holds one synthesis adapter per TTS model for the speech benchmark
(`examples/speech/benchmark`). The models are those with fewer than 4.5B parameters listed at
<https://5uck1ess.github.io/tts-bench/listen.html> (read on 2026-11-10; parameter counts are
that page's unless a row says otherwise).

**The Status column says what is known of each adapter.** `run on CUDA` means it produced audio
from the published weights on an RTX 5090, with the seconds per take and the word error rate
the benchmark's recognizer measured on it; `not run` means it follows the model's published
inference code and only its unit test, which replaces the model with a fake, has exercised it.
Every environment a benchmark worker installs is for Python 3.12 and locks numpy 2.5.4 and
soundfile 0.14.0, the versions the benchmark's synthesis node is keyed with.

## Structure of an adapter

`<name>.py` follows `audio8.py`:

- `MODEL_ID`, `MODEL_REVISION`: the published weights, pinned to one commit.
- `load_<name>(model_id, revision, checkpoint)`: cached; imports its libraries inside.
- `batch_<name>(spec, requests)`: per request an `Audio` or the exception that take failed with
  (`GenerationLimitError` at the model's cap, `RuntimeError` for no audio). Each take uses its
  own `request.seed`.
- `synthesize_<name>(spec, request)`: a batch of one; `synthesize_<name>.batch = batch_<name>`.
- `test_<name>.py`: the adapter's own logic against a fake model.
- `<name>_env/`: the uv environment (`pyproject.toml`, `uv.lock`), written by `uv lock`.

Shared code: `takes.py` (one take's audio or failure, the loop for models without batched
inference, seeding), `checkpoints.py` (below), `sources.py` (the checkout of a model whose
inference code is a source tree, not a package).

## Weights from the checkpoints table

A checkpoint is one row of `mv_checkpoints`, the table metrics-viewer shows checkpoints
from. The benchmark takes the rows to run by id:

```python
run_benchmark(["ming-base", "ming-current"], voices=voices)
```

A row's `name` picks its adapter in `adapters.py`. The benchmark's `requests` view joins
each take to its row, and the adapter's one synthesis op reads the row's `blob` as a file;
the adapter gets that file's path as `spec["checkpoint"]` and loads it in place of the
model's weights file. A row without a `blob` loads the published revision. Open points of
this contract:

- A row holds one file. The table does not say how a model of several files is stored. Each
  adapter replaces its main generative model and takes every other file (codec, vocoder,
  tokenizer, configuration) from the published revision.
- The table does not say the file's format. Each adapter expects the format of the file it
  replaces: a state dict (safetensors or `torch.save`), the model's own checkpoint layout, or
  the ONNX, GGUF or TFLite file itself. Models published as several shards (Breeze TTS 2,
  Maya1, Sesame CSM, VibeVoice 1.5B, Fish Speech S2-Pro, Orpheus) expect one file with the
  whole state dict.
- F5-TTS, WavTTS and NeuTTS Nano choose the format from the file's name; a blob's local name
  may not carry that suffix.

## Adapters

Batching: `real` sends the takes to the model together; `loop` runs one take per call,
because the published code has no batched call or draws every row from one random stream.

| Model | File | Parameters | Languages | Voice cloning | Batching | Environment | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Audio8 TTS 0.6B (compiled) | `audio8_fast.py` | 601M | 11; Polish: yes | audio + text | loop | `audio8_fast_env/` | run on CUDA; CUDA only |
| Audio8 TTS Preview 0.1B | `audio8_01b.py` | 170M | 8 on the model card (page: 11); Polish: no | audio + text | real | `audio8_fast_env/` | run on CUDA, English: 2.9 s per take in batches of 16 after a 56 s first batch, 0.7% word error rate on 30 takes |
| Audio8 TTS Realistic 0.6B | `audio8_realistic.py` | 601M | 23; Polish: yes | audio + text | loop on CUDA, real elsewhere | `audio8_fast_env/` | run on CUDA in the compiled loop of `audio8_fast.py`, Polish and English: 1.7 s per take after an 11 s first take, 3 GB of GPU memory; word error rate 3.6% on the 136 English takes and 8% on 29 Polish ones, and a one-word text is sometimes followed by "said"; its Transformers code on padded batches of 16 takes 2.3 s per take and 12 GB, and was not run on a CPU |
| AuK | `auk.py` | 1.53B | zh, en; Polish: no | audio | loop | `auk_env/` | not run |
| AuK-Flash | `auk_flash.py` | 1.53B | zh, en; Polish: no | audio | loop | `auk_env/` | not run |
| AuroraTTS-100K | `auroratts.py` | 95.6K | en; Polish: no | no, one voice | loop | `auroratts_env/` | not run; fetches NLTK data at first use |
| Breeze TTS 2 | `breeze_tts2.py` | 3.47B | en, zh; Polish: no | audio + text | loop | `breeze_tts2_env/` | run on CUDA (bfloat16, upstream's `fast_all` CUDA graphs, captured as shapes first appear), English: 2.1 s per take after a 41 s first take (128 s in a new environment; 136 takes in 318 s), 10 GB of GPU memory, 1.9% word error rate on the 136 takes, none at the cap; a one-word text sometimes gains a word; CUDA only; code is a source tree fetched at load; the text encoder runs with PyTorch's attention, where the checkpoint asks for flash-attn |
| Chatterbox | `chatterbox.py` | 1.2B | 23 (multilingual T3); Polish: yes | audio | real | `chatterbox_env/` | run on CUDA, Polish and English, beside a benchmark job on the same GPU: 24 takes in batches of 16 in 84 s, 20 s of it the load (2.6 s per take: T3 needs 23 to 33 ms for each speech token of a group's longest take, the decoder 0.55 s per take), about 15 minutes projected for 374 takes, over the 10 minutes a model has beside scoring, 9 GB of GPU memory; word error rate 3.7% on 9 English takes and 7.9% on 15 Polish ones, all of it numbers and dates that the recognizer writes as digits; T3 decodes 8 takes at a time, each as a row with and a row without its text, in the adapter's loop over upstream's modules, each take sampling from its own seed (`generate` takes one text); the cap is 1000 speech tokens (40 s); environment as Chatterbox Turbo |
| Chatterbox Turbo | `chatterbox_turbo.py` | 744M | en; Polish: no | audio | real | `chatterbox_env/` | run on CUDA, English, beside a benchmark job on the same GPU: 0.7 s per take in batches of 16 after a 23 s first batch (136 takes in 116 s), 11 GB of GPU memory, 3.8% word error rate on the 136 takes; a one-word text sometimes gains a word or is not heard; T3 decodes 8 takes at a time in the adapter's loop over upstream's modules, each take sampling from its own seed (`generate` takes one text: 6.5 s per take beside another job, with the same word error rate on 24 takes); the cap is 1001 speech tokens (40 s); the lock is for Python 3.12 and overrides Chatterbox's torch 2.6.0 with 2.8.0 and its numpy cap with 2.5.4: in that environment 24 takes in batches of 16 take 78 s beside another job, 62 s of it the first batch, with 6.2% word error rate, the transcripts of the Python 3.13 lock |
| Coqui XTTS-v2 | `coqui.py` | 750M | 17; Polish: yes | audio | loop | `coqui_env/` | run on CUDA, Polish and English, on a GPU that other jobs used at the same time: 2.4 s per take after a 20 s first take (15.5 minutes projected for 374 takes); word error rate 9% in English and 8% in Polish on 48 takes, most of it spoken numbers that the recognizer writes as digits, and one take was silent; a text over the language's character limit is split at its sentences; the package's DeepSpeed fast path was not tried; the lock leaves out pysbd, whose top-level `examples` package hides this repository's, and adds six and spaCy |
| CosyVoice 3 0.5B | `cosyvoice.py` | 0.5B | zh, en, ja, ko, de, es, fr, it, ru; Polish: no | audio + text | loop | `cosyvoice_env/` | run on CUDA (float32), English: 4.2 s per take after a 42 s first take; sentences transcribe correctly, a one-word text often gains or loses a word; the lock uses torch 2.8.0 and CPU onnxruntime |
| Dia 1.6B-0626 | `dia.py` | 1.6B | en; Polish: no | audio + text | real | `dia_env/` | run on CUDA (float16), English, beside a benchmark job on the same GPU: 136 takes in batches of 16 in 488 s (3.1 s per take after a 120 s first batch, 40 s of it the load), 14 GB of GPU memory, 5.8% word error rate on the 136 takes, none at the cap of 3072 frames (36 s) that reference and take share; a text of one to three words is sometimes not heard or another word; 8 takes decode together, each sampling from its own seed, and a step attends to the frames written so far, where the package reads its whole cache (16.4 s per take one at a time); the package's `use_torch_compile` was not tried; the codec is the package's file (same SHA-256), loaded from `descript/descript-audio-codec` in the Hub's cache at a pinned revision, where the package downloads it into `~/.cache/descript`; the lock overrides Dia's torch 2.6.0 from the CUDA 12.6 index, which has no kernels for an RTX 5090, with torch 2.8.0 |
| dots.tts (soar) | `dots_tts.py` | 2B | 24; Polish: yes | audio + text | loop | `dots_tts_env/` | run on CUDA (bfloat16, compiled steps), Polish and English: 1.4 s per take after a 75 s first take, 11 GB of GPU memory; 3 of 374 takes stopped after 0.16 s |
| DramaBox | `dramabox.py` | 3.3B | en; Polish: no | audio | loop | `dramabox_env/` | not run; needs CUDA; code fetched at load |
| Echo-TTS | `echo.py` | 2.8B | en; Polish: no | audio | loop | `echo_env/` | run on CUDA; code fetched at load |
| F5-TTS v1 | `f5tts.py` | 330M | zh, en; Polish: no | audio + text | loop | `f5tts_env/` | run on CUDA, English: 1.3 s per take after a 12 s first take, 0% WER on 16 takes; a transcript in capitals is put in sentence case; the whole reference is used, where `F5TTS.infer` cuts it to 12 s; the lock pins torch 2.8.0, whose torchaudio reads audio without FFmpeg |
| FireRedTTS3 | `firered3.py` | 2.12B | 24; Polish: yes | audio + text | loop | `firered3_env/` | run on CUDA, Polish and English, with the flow head uncompiled: 6.8 s per take after a 36 s first take, 14 GB of GPU memory; with the flow head compiled 4 takes took 2.6 to 3.6 s each (35 ms of every 160 ms of audio is the backbone's step); word error rate not measured; CUDA only; cap not observable; the lock takes flash-attn's published wheel for Python 3.12 and torch 2.8 |
| Fish Speech 1.5 | `fish_15.py` | ~500M | 13; Polish: yes | audio + text | loop | `fish_15_env/` | run on CUDA (bfloat16, compiled step), Polish and English: 0.7 s per take after a 200 s first take (28 s with a warm compile cache), 3.3 GB of GPU memory; the lock overrides Fish Speech's numpy cap and leaves out PyAudio |
| Fish Speech S2-Pro | `fish_s2.py` | 4B (safetensors: 4.56B) | 80+; Polish: yes | audio + text | loop | `fish_s2_env/` | run on CUDA; compiles for about 6 minutes at load; 21 GB of GPU memory |
| Higgs Audio v3 TTS | `higgs_v3.py` | 4B (safetensors: 4.65B) | 100; Polish: yes | audio + text | real | `higgs_v3_env/` | run on CUDA through the mlx-audio port, because Boson publishes a server only: 0.9 s per take in batches of 4 after a 24 s first batch, within 16 GB of GPU memory (16 long texts at once need more and fail the device), 0% word error rate on 13 English takes and 8% on 19 Polish ones; the env adds CPU PyTorch, which mlx-audio reads the codec's tensors with |
| Hojo-TTS-Light 40M | `hojo_40m.py` | 84.5M | zh, en; Polish: no | no, fixed voices | loop | `hojo_40m_env/` | not run; runs upstream's `onnx_model.py`, fetched at a pinned commit at load |
| Hojo-TTS-Light 80M | `hojo_80m.py` | 167M | zh, en; Polish: no | audio + text | loop | `hojo_40m_env/` | run on CUDA (ONNX Runtime, the language model's cache kept on the GPU), English: 3.7 s per take after an 8 s first take (10.5 s per take with the runtime's own loop), 3 GB of GPU memory; word error rate 12% on 24 takes: 2% on sentences, and a text of one or two words is sometimes said twice or followed by the end of the reference; runs upstream's `onnx_model.py`, fetched at a pinned commit at load; numpy 2.5.4, where upstream asks for numpy below 2 |
| IndexTTS-2 | `indextts.py` | 1.5B | zh, en; Polish: no | audio | loop | `indextts_env/` | not run; auxiliary models unpinned |
| IndexTTS-2.5 | `indextts25.py` | 0.97B | zh, en, ja, es, ar; Polish: no | audio | loop | `indextts25_env/` | run on CUDA (float32), English: 3.6 s per take after a 31 s first take (4.1 s per take in bfloat16), 0.5% word error rate on 24 takes; the first take of a new environment waits 60 s more while the text normalizer builds its grammars; w2v-BERT, BigVGAN and CAM++ are pinned and linked into the model directory, where the package otherwise copies the Hub cache's snapshot of w2v-BERT, however partial; the lock overrides IndexTTS's numpy pin |
| Inflect-Micro v2 | `inflect_micro.py` | 9.36M | en; Polish: no | no, one voice | loop | `inflect_micro_env/` | not run; cap not observable |
| Inflect-Nano v2 | `inflect_nano.py` | 3.96M | en; Polish: no | no, one voice | loop | `inflect_micro_env/` | not run; cap not observable |
| KittenTTS Nano 0.1 | `kittentts.py` | 15M (model card; page: <100M) | en; Polish: no | no, fixed voices | loop | `kittentts_env/` | not run; the ONNX graph takes no seed |
| KittenTTS Nano 0.8 | `kittentts08.py` | 15M | en; Polish: no | no, fixed voices | loop | `kittentts08_env/` | not run; the ONNX graph takes no seed |
| KittenTTS 2 | `kittentts2.py` | 1.7B | 16; Polish: yes | audio + text, or built-in voices | real on CUDA (vLLM), loop on CPU | `kittentts2_env/` | run on CUDA (vLLM, bfloat16), Polish and English: 0.6 s per take in batches of 16 after a 45 s first batch (4 minutes more while vLLM compiles the first time on a machine); vLLM reserves a quarter of the GPU; cap not observable; its decoder downloads unpinned; the lock overrides vLLM's numpy and numba caps |
| Kokoro | `kokoro.py` | 82M | en, es, fr, hi, it, ja, pt, zh (the adapter speaks English); Polish: no | no, fixed voices: every take without `voice.parameters["voice"]` is spoken by `af_heart` | loop | `kokoro_env/` | run on CUDA, English, beside a benchmark job on the same GPU: 0.11 s per take after an 11 s first take (22 s in a new environment; 136 takes in 24 s), 2.3 GB of GPU memory, 5.1% word error rate on the 136 takes, all of it the numbers and dates texts that the recognizer writes as digits (0% on the other 120); the reference recording and its transcript are not used, so voice similarity measures `af_heart` against each reference; the 54 voices and the package's language codes hold no Polish (`p` is Brazilian Portuguese); the phonemizer uses the espeak-ng library of its `espeakng-loader` wheel, none from the system |
| LFM2.5-Audio 1.5B | `lfm2_audio.py` | 1.5B | en; Polish: no | no, fixed voices | loop | `lfm2_audio_env/` | not run; the package decodes on CUDA only |
| LFM3-Audio 2B | `lfm3_audio.py` | 2.0B | 18; Polish: yes | no, female or male | loop | `lfm3_audio_env/` | not run; default cap is 256 tokens (about 20 s) |
| LinnetTTS | `linnet.py` | 41.4M | en; Polish: no | no, fixed voices | loop | `linnet_env/` | not run; CPU only; the native runtime was not read |
| LongCat-AudioDiT 1B | `longcat_1b.py` | 1.42B | zh, en; Polish: no | audio + text | loop | `longcat_1b_env/` | run on CUDA, English: 1.2 s per take; code fetched at load; reference and take share 30 s, so the 250 and 500 character texts are takes at the cap |
| LongCat-AudioDiT 3.5B | `longcat_3p5b.py` | 3.83B | zh, en; Polish: no | audio + text | loop | `longcat_1b_env/` | not run; code fetched at load |
| LuxTTS | `luxtts.py` | 123M | en; Polish: no | audio | loop | `luxtts_env/` | run on CUDA, English: 0.4 s per take after a 17 s first take, 4% word error rate on 34 takes; the whole reference is the prompt, where `encode_prompt` cuts it at 5 s and a take then often loses its first sentence (17%); its Whisper (`openai/whisper-base`) downloads unpinned; revision and checkpoint apply on CUDA only; the lock overrides LinaCodec's torch from the CUDA 12.6 index with torch 2.8.0 |
| Magpie-TTS | `magpie.py` | 357M (model card: 364M) | 12 on the model card; Polish: no | no, fixed voices | loop | `magpie_env/` | not run; cap not observable |
| Mars5-TTS | `mars5.py` | 1.2B | en; Polish: no | audio + text | loop | `mars5_env/` | not run; cap not observable; Vocos and Encodec unpinned |
| Maya1 | `maya1.py` | 3B (model card: 3.30B) | en; Polish: no | no, voice from a text description | loop | `maya1_env/` | not run |
| MeloTTS | `melotts.py` | ~52M | en (this checkpoint); Polish: no | no, fixed voices | loop | `melotts_env/` | not run; needs `python -m unidic download` after install |
| MetaVoice-1B | `metavoice.py` | 1.2B | en; Polish: no | audio (30 s or more) | loop | `metavoice_env/` | not run: `synthesise` refuses a reference under 30 s ("The audio file is too short. Please provide an audio file that is at least 30 seconds long to proceed."), and the benchmark's references last 6 to 14 s; the environment is for Python 3.10 without the benchmark's numpy and soundfile, because av 12.0.0 has no Python 3.12 wheel and builds only against FFmpeg's libraries; CUDA only; cap not observable |
| MioTTS 0.1B | `miotts_01b.py` | 0.1B | en, ja; Polish: no | audio | real | `miotts_01b_env/` | run on CUDA, English: 24 takes in batches of 16 in 50 s, 26 s of it the first batch with the load, under 4 minutes projected for 136 takes (a batch lasts as long as its longest take, at most 700 tokens), 5.4 GB of GPU memory; word error rate 6.8% on 23 takes, on sentences 0% to 3% (a one-word text gained a word, a date was written in digits); the 499-character text reached the cap of 700 tokens (28 s), and the published server refuses a text over 300 characters; upstream publishes a server, the adapter generates with transformers (Mamba's slow path: `mamba-ssm` is not in the lock), each take sampling from its own seed |
| MioTTS 0.6B | `miotts_06b.py` | 0.6B | en, ja; Polish: no | audio | real | `miotts_01b_env/` | run on CUDA, English, beside other jobs on the same GPU: 24 takes in batches of 16 in 51 s, 30 s of it the first batch with the load, under 4 minutes projected for 136 takes (one take at a time: 5.8 s per take, 13 minutes), GPU memory not measured; word error rate 7.6% on 23 takes in batches, 0% on sentences (a one-word text gained a word, numbers were written in digits), and 0.5% on the same takes one at a time; 1 of 24 takes (the punctuation text) wrote tokens up to the cap of 700 (28 s); as MioTTS 0.1B |
| MiraTTS | `miratts.py` | 0.5B | en; Polish: no | audio | loop | `miratts_env/` | run on CUDA (TurboMind, bfloat16), English: 1.4 s per take after a 21 s first take, 5% word error rate on 32 takes, and a text of one to three words often gains a word; a take stops at 1024 tokens (20 s), so the 500 character text reaches the cap; a batch generated together transcribes at 22% (12% with the engine's prefix cache off), so the takes run one per call; the codec's ONNX sessions run on the CPU, because the locked onnxruntime-gpu needs CUDA 13; the lock pins torch 2.8.0 with its torchaudio; CUDA only; model card licence is CC-BY-NC-SA 4.0 (page: MIT) |
| MOSS-TTS-Nano | `moss_tts_nano.py` | 100M | 20 on the model card; Polish: yes | audio | real | `moss_tts_nano_env/` | run on CUDA (bfloat16), Polish and English: 0.6 s per take in batches of 16 after a 12 s first batch (4 s per take one at a time), 2 GB of GPU memory; word error rate 6% in English and 24% in Polish on 48 takes, the same one take at a time; the lock uses torch 2.8.0: the PyPI wheel of 2.7.0, which upstream pins, has no CUDA kernels for an RTX 5090 |
| NeuTTS Air | `neutts_air.py` | 748M | en; Polish: no | audio + text | loop | `neutts_air_env/` | not run; gated repository; cap not observable |
| NeuTTS Nano | `neutts_nano.py` | 229M | en (this repository); Polish: no | audio + text | loop | `neutts_air_env/` | not run; gated repository |
| OmniVoice | `omnivoice.py` | ~1B | 600+; Polish: yes | audio + text | loop | `omnivoice_env/` | run on CUDA (float16), Polish and English: 1.1 s per take |
| OpenVoice v2 | `openvoice.py` | ~100M | en base speaker; Polish: no | audio | loop | `openvoice_env/` | run on CUDA, English: 0.25 s per take, 19 s to the first take with the weights on disk (50 s with their download), projected 0.9 min for the 136 takes; 1.9 GB of GPU memory; word error rate 0.007 on 24 takes; the lock replaces OpenVoice's dependency metadata, overrides MeloTTS's pins of transformers and fugashi (no wheels for Python 3.12) and librosa, and leaves out unidic (MeCab opens the dictionary of unidic-lite); MeloTTS loads its BERT models, NLTK its tagger and the converter its watermark model at unpinned revisions |
| Orpheus-TTS 3B | `orpheus.py` | 3.3B | en; Polish: no | no, fixed voices | real | `orpheus_env/` | not run; CUDA only (vLLM); gated repository |
| OuteTTS 1.0 1B | `outetts.py` | 1B | 23; Polish: yes | audio (Whisper transcribes it) | loop | `outetts_env/` | run on CUDA (bfloat16, Transformers backend), Polish and English, 8 takes: word error rate 1.3% in English and 9% in Polish, but a take needs 3.3 times its audio's length (24 s for 7 s of speech) and each new reference 7.5 s more for Whisper, about 155 minutes for 374 takes; the package's vLLM, EXL2 and llama.cpp backends were not tried; Whisper's weights stay with the Hub's files and its audio is read without ffmpeg; cap not observable |
| Parler-TTS Mini v1 | `parler.py` | 878M | en; Polish: no | no, voice from a text description | loop | `parler_env/` | not run; cap derived from audio length |
| Phonon 31m | `phonon_31m.py` | 41.1M | en; Polish: no | no, fixed voices | loop | `phonon_31m_env/` | not run; cap not observable |
| Phonon 40m | `phonon_40m.py` | 50.5M | en (this repository); Polish: no | no, fixed voices | loop | `phonon_31m_env/` | not run; gated repository |
| Piper | `piper.py` | not published (page: ~25 MB files) | 35; Polish: yes | no, fixed voices | loop | `piper_env/` | not run; the API takes no seed |
| Qwen3-TTS 0.6B CustomVoice | `qwentts_06b.py` | 0.6B | 10; Polish: no | no, fixed voices | loop | `qwentts_06b_env/` | not run |
| Qwen3-TTS 1.7B | `qwentts_17b.py` | 1.7B | 10; Polish: no | audio + text | loop | `qwentts_17b_env/` | run on CUDA (bfloat16, CUDA graphs of faster-qwen3-tts, the page's CUDA-graph runtime), English, beside a benchmark job on the same GPU: 2.0 s per take after a 12 s first take (136 takes in 276 s), 7 GB of GPU memory, 1.3% word error rate on the 136 takes, none at the cap; a one-word text sometimes gains words; a seed set before a take reaches the sampling inside the replayed graphs; CUDA only; the lock pins transformers 5.15.1, which qwen-tts-hf 0.1.1.post1 was released against: its codec does not load on 5.18 or 5.22 |
| ribt | `ribt.py` | 54M | en; Polish: no | audio | loop | `ribt_env/` | run on CUDA, English: 24 takes in batches of 16 in 23 s with no compiled program cached (6 processes at a time, 15 s for the first batch), about 2.5 minutes projected for 136 takes, about 6 GB of GPU memory (1.3 GB a process for a take of 8 s, 3.5 GB for one of 30 s); word error rate 4.8% on 24 takes, 0% to 5% on sentences (numbers were written in digits); needs the `ribt-tts` binary built with cargo for CUDA from the source with `ribt_env/ptx_cache.patch`, one process per take: without the patch a process compiles its CUDA programs for 13 s (6.5 s per take, 15 minutes for 136 takes), with it the audio is the same to the bit; the voice is the model's own, a reference moves it only partly |
| sanoTTS Amy | `sanotts_amy.py` | 1.46M | en; Polish: no | no, one voice | loop | `sanotts_amy_env/` | not run; the model draws no noise, so the seed is unused |
| sanoTTS Heart-Nano | `sanotts_heart_nano.py` | 294K | en; Polish: no | no, one voice | loop | `sanotts_amy_env/` | not run |
| Scylla's Band | `scyllasband.py` | ~131M | en, es, it, fr, de, vi; Polish: no | no, fixed voices | loop | `scyllasband_env/` | not run; CPU only |
| Sesame CSM-1B | `sesame.py` | 1B (safetensors: 1.55B) | en; Polish: no | audio + text | loop | `sesame_env/` | not run; gated repository, generation defaults not read |
| Soprano 1.1 80M | `soprano.py` | 80M | en; Polish: no | no, one voice | loop | `soprano_env/` | not run |
| Sopro V2 Turbo | `sopro.py` | 120M | en, pt, fr, de; Polish: no | audio | loop | `sopro_env/` | run on CUDA, English: 0.4 s per take after a 5 s first take, 2 GB of GPU memory, 0.9% word error rate on 34 takes; the lock pins torch 2.8.0, whose torchaudio reads audio without FFmpeg |
| SteerTTS | `steertts.py` | 40.8M | en; Polish: no | audio, or fixed voices | loop | `steertts_env/` | not run; gated repository; Vocos and WavLM unpinned |
| Step-Audio-EditX | `step_editx.py` | 3B | zh, en, ja, ko; Polish: no | audio + text | loop | `step_editx_env/` | run on CUDA (vLLM in bfloat16, the vocoder in float32 with CUDA graphs), English: 2.1 s per take after a 36 s first take (136 takes in 317 s), 2.1% word error rate on the 136 takes, none at the cap of 8192 tokens; a text of two or three words sometimes gains or changes a word; vLLM reserves 0.28 of the GPU, 12 GB in all on 8 takes (16.5 GB at 0.35 on the 136); a reference is tokenized once per file (4.2 s per take without); CUDA only; code is a source tree fetched at load; the reference is read with soundfile, where the locked torchaudio 2.9.1 needs FFmpeg; the lock overrides vLLM's numba pin, which caps numpy below 2.3; batched vLLM calls were not tried |
| StyleTTS 2 | `styletts2.py` | ~148M | en; Polish: no | audio | loop | `styletts2_env/` | run on CUDA, English: 0.43 s per take after a 62 s first take with its downloads, 0% word error rate on 8 takes; the package fetches its aligner, pitch extractor and PL-BERT from the code repository's `main`, which is not pinned; the lock overrides the package's numpy, soundfile and torch pins |
| StyleTTS 2 Polish (custom checkpoint) | `styletts2_pl.py` | 160M (the checkpoint's tensors) | pl; Polish: yes, English: no | audio | loop | `styletts2_pl_env/` | run on CUDA, Polish: 0.21 s per take after a 10 s first take (the 238 Polish takes in 61 s, none failed), 1.5 GB of GPU memory; word error rate 7.6% on the 238 takes, 4.3% without the numbers and dates texts that the recognizer writes as digits; a final "ą" is heard as "o" and "sprawdzę" as "sprawdzie"; no published weights: the checkpoint is the row's file, built with the modules of yl4579/StyleTTS2 (a source tree fetched at load) from the checkpoint's own configuration and loaded strictly; phonemes are espeak-ng's (`pl`, IPA with tie bars, the library of `espeakng-loader`), the tie bar is token 177 of the 178 (without it the word error rate is 6.4% in place of 4.3%) and the nasal tilde has no token; a take is spoken sentence by sentence (the repository's long-form inference), a sentence over 512 tokens is the limit |
| Supertonic 3 | `supertonic.py` | 99M | 31; Polish: yes | no, fixed voices | loop | `supertonic_env/` | not run; CPU only |
| SupraTTS 0.1 Beta | `supratts.py` | 43.5M | en; Polish: no | no, one voice | loop | `supratts_env/` | not run; needs `espeak-ng` |
| Underdog Woof | `woof.py` | 38.2M | en; Polish: no | no, fixed voices | loop | `woof_env/` | not run; cap not observable |
| Vaniq-Edge | `vaniq.py` | 8.91M (model card: 8.5M) | en; Polish: no | no, one voice | loop | `vaniq_env/` | not run |
| VibeVoice 1.5B | `vibevoice_15b.py` | 1.5B | en, zh; Polish: no | audio | real | `vibevoice_15b_env/` | run on CUDA (bfloat16), English, in padded batches of 8 takes, each take drawing its diffusion noise from its own seed: with the GPU to itself 24 takes in batches of 16 in 82 s, 57 s of it the first batch with the download and the load (3.1 s per take after it, 7.9 minutes projected for 136 takes), 8.5 GB of GPU memory, 7% word error rate (2% without a one-word take that gains a word and a numbers take written as digits); not measured in batches of 8 beside another job, where batches of 4 need 8.4 s per take (21 minutes projected, too slow) and one take per call 6.1 s (14.5 minutes projected, 0% word error rate on 8 takes); none at the cap |
| VibeVoice Realtime 0.5B | `vibevoice_realtime.py` | 0.5B | en; Polish: no | no, fixed voices | loop | `vibevoice_15b_env/` | not run; voice presets are pickled `.pt` files from the code repository |
| VoxCPM2 2B | `voxcpm.py` | 2B | 30; Polish: yes | audio + text | loop | `voxcpm_env/` | run on CUDA (bfloat16, compiled steps), Polish and English: a 160 ms patch of audio takes 37 ms with the GPU to itself (1.8 s for a take of average length) and up to 78 ms while other jobs use the GPU (3.0 s per take in a smoke run of 24), after a 150 s first take (37 s with a warm compile cache), 6 GB of GPU memory; word error rate 0% on 9 English takes and 4% on 15 Polish ones; cap derived from audio length and not reached; the lock pins numpy 2.5.4 and torch 2.8.0 |
| Voxtral 4B TTS | `voxtral.py` | 4B | en, fr, es, pt, it, nl, de, ar, hi; Polish: no | no, fixed voices (the open checkpoint has no audio encoder) | loop | `voxtral_env/` | not run; the flow noise is not seeded by the request |
| WavTTS 0.67B | `wavtts.py` | 0.67B | zh, en; Polish: no | audio + text | loop | `wavtts_env/` | run on CUDA, English: 2.8 s per take after a 19 s first take (43 s in a new environment), 6.6 minutes projected for 136 takes, 2.5 GB of GPU memory seen on short takes (the peak was not measured); word error rate 4.1% on 24 takes (19% with the transcripts in capitals: the take then spells letters of the reference); a transcript in capitals is put in sentence case; the whole reference is used, where `preprocess_ref_audio_text` cuts it to 12 s; a word in capitals in the text is spelled; the lock overrides WavTTS's numpy cap and pins torch 2.8.0; the weights file is 10.3 GB |
| ZipVoice 123M | `zipvoice.py` | 123M | zh, en; Polish: no | audio + text | loop | `zipvoice_env/` | run on CUDA, English: 1.0 s per take after an 8 s first take, 4% word error rate on 34 takes (1% without a one-word take of 0.2 s that is not heard); code fetched at load; the lock adds urllib3, which lhotse imports without declaring it |
| Zonos v0.1 | `zonos.py` | 1.6B | multilingual; Polish: yes | audio | loop | `zonos_env/` | run on CUDA, Polish and English, too slow for the benchmark: 5.9 s per take after a 54 s first take (a take needs 0.7 times its audio's length, and a take at the 30 s cap up to 79 s), about 37 minutes projected for 374 takes, 7 GB of GPU memory; word error rate 11% on 23 English takes (one take of no audio, one that stops after its first sentence) and 28% on 23 Polish ones, where words are mispronounced and numbers are read in English; the 500 character texts reach the cap; `generate` with `batch_size=8`, each row from its own seed, was tried and is no faster (6.9 s per take, same word error rates), because every row runs until the longest ends; code is a source tree fetched at load, because the wheel built from the repository leaves out `zonos.backbone`; the speaker model runs on the CPU, where its mel filters can be built; DAC and speaker model unpinned |
| ZONOS3-Mini (ggml Q4) | `zonos3_mini.py` | 800M (about 100M active) | en, fr, de, es, it, pt, ja, zh, ko; Polish: no | audio, or default voices | real | `zonos3_mini_env/` | run on CUDA, English: 0.27 s per take in batches of 16 (the server runs 8 at once), 12 s to the first batch with the weights on disk (45 s with their download), the 136 takes in 44 s; 10.2 GB of GPU memory; word error rate 0.062 on 24 takes (0.00–0.05 outside the numbers and dates texts); needs the `zonos3-server` binary built with CMake (`-DGGML_CUDA=ON`) and `setpriv` (util-linux), which stops the server with its worker; the server reads a reference through FFmpeg, which the adapter replaces with a soundfile and soxr reader |

## Listed models without an adapter here

| Model | Parameters | Reason |
| --- | --- | --- |
| Audio8 TTS Preview 0.6B | 601M | `audio8.py` |
| Ming-3.0-TTS 0.5B | 1.48B | `ming.py`, the training-format checkpoint; its spec names local files, not a published revision |
| Pocket-TTS v4 | 100M | `pocket.py`, the training-format checkpoint; its spec names local files, not a published revision |
| Pocket TTS (Kyutai, English) | 100M | `pocket_base.py` with `pocket_base_env/`; the weights are gated |
| KittenTTS 2 (C++ CPU) | 1.7B | the weights of `kittentts2.py` in another runtime |
| Sopro V2 Turbo (streaming) | 120M | the weights of `sopro.py` in streaming mode |
| SteerTTS (no refiner) | 23.1M | `steertts.py` with `inference: {"flow": false}` |
| Fish Audio Drama 3 (ComfyUI port) | 35.9B | 4.5B parameters or more |
| Ming-3.0-TTS tiny | 8.98B | 4.5B parameters or more |
| Miso TTS 8B | 8.2B | 4.5B parameters or more |
| MOSS-TTS v1.0 | 8B | 4.5B parameters or more |
| MOSS-TTS v1.5 | 8B | 4.5B parameters or more |
| VibeVoice 7B | 7B | 4.5B parameters or more |
| Zonos2 | 8B | 4.5B parameters or more |

## Tests

```sh
PYTHONPATH=python:. examples/speech/benchmark/.venv/bin/python -m unittest discover -s examples/speech/models -t . -p "test_*.py"
```
