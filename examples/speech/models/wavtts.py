"""WavTTS: a 0.67B flow-matching DiT on the F5-TTS code base that generates the raw 16 kHz
waveform, Chinese and English, no Polish, MIT code and CC-BY-NC 4.0 weights. It clones the
voice of a reference recording and needs its transcript.

Status: written from the published API, not run against weights.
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
    """One audio per request, or the exception that take failed with. `infer_process`
    takes one text per call, and the batched `CFM.sample` under it one seed for all its
    rows, so the takes run in a loop."""
    infer, model, device = load_wavtts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(nfe_step=50, cfg_strength=3.0, speed=1.0)
    settings.update(spec.get("inference", {}))

    def quiet(*_):
        pass

    def generate(request):
        reference, transcript = infer.preprocess_ref_audio_text(
            str(request.voice.reference_audio), request.voice.reference_text, show_info=quiet
        )
        seed_torch(request.seed)
        samples, sample_rate, _ = infer.infer_process(
            reference,
            transcript,
            request.text,
            model,
            show_info=quiet,
            progress=None,
            device=device,
            **settings,
        )
        # The length is set from the text, in chunks far below the model's 40.96 s clamp: there is no cap to reach.
        return take("WavTTS", [] if samples is None else samples, sample_rate)

    return each(requests, generate)


def synthesize_wavtts(spec, request):
    (audio,) = batch_wavtts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_wavtts.batch = batch_wavtts
