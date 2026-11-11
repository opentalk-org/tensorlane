"""WavTTS: a 0.67B flow-matching DiT on the F5-TTS code base that generates the raw 16 kHz
waveform, Chinese and English, no Polish, MIT code and CC-BY-NC 4.0 weights. It clones the
voice of a reference recording and needs its transcript.

Status: run on CUDA (RTX 5090), English: 2.8 s per take after a 19 s first take, 4% word
error rate on 24 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "worstchan/WavTTS"
MODEL_REVISION = "93b36eb811f213fbe305d040874c0d434cfa92a8"
WEIGHTS = "model_1200000.pt"


@cache
def load_wavtts(model_id, revision, checkpoint):
    from importlib.resources import files

    import torch
    from huggingface_hub import hf_hub_download
    from hydra.utils import get_class
    from omegaconf import OmegaConf
    from wavtts.infer import utils_infer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    weights = hf_hub_download(model_id, WEIGHTS, revision=revision) if checkpoint is None else checkpoint
    config = OmegaConf.load(str(files("wavtts").joinpath("configs/WavTTS.yaml"))).model
    model = utils_infer.load_model(
        get_class(f"wavtts.model.{config.backbone}"),
        config.arch,
        weights,
        device=device,
        cfm_kwargs=config.cfm,
        waveform_kwargs=config.waveform,
    )
    return utils_infer, model, device


def batch_wavtts(spec, requests):
    """One audio per request, or the exception that take failed with. `infer_batch_process`
    generates the chunks of one text, and the batched `CFM.sample` under it draws all its
    rows from one seed, so the takes run in a loop."""
    infer, model, device = load_wavtts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(nfe_step=50, cfg_strength=3.0, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        # `preprocess_ref_audio_text` first cuts a recording over 12 s, and the transcript of
        # the whole recording then sets a wrong speaking rate: the recording is used as it
        # is, with the transcript ended and the text split as `infer_process` does.
        transcript = request.voice.reference_text
        if transcript.isupper():
            # The model spells a transcript in capitals letter by letter, and then speaks
            # letters of the reference in the take (19% WER against 4% in sentence case).
            transcript = transcript[0] + transcript[1:].lower()
        if not transcript.endswith((". ", "。")):
            transcript += " " if transcript.endswith(".") else ". "
        samples, rate = _reference(str(request.voice.reference_audio))
        room = len(transcript.encode()) / (samples.shape[-1] / rate) * (22 - samples.shape[-1] / rate)
        chunks = infer.chunk_text(request.text, max_chars=int(room * settings["speed"]))
        seed_torch(request.seed)
        # The length is set from the text, in chunks far below the model's 40.96 s clamp: there is no cap to reach.
        samples, sample_rate, _ = next(
            infer.infer_batch_process(
                (samples, rate), transcript, chunks, model, progress=None, device=device, **settings
            )
        )
        return take("WavTTS", [] if samples is None else samples, sample_rate)

    return each(requests, generate)


@cache
def _reference(path):
    """A recording's samples (channels, time) and rate. `infer_process` reads it with
    torchaudio, by the file's suffix; a checkpoint row's reference is a file without one."""
    import soundfile
    import torch

    samples, rate = soundfile.read(path, dtype="float32", always_2d=True)
    return torch.from_numpy(samples.T), rate


def synthesize_wavtts(spec, request):
    (audio,) = batch_wavtts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_wavtts.batch = batch_wavtts
