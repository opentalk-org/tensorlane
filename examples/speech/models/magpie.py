"""Magpie-TTS Multilingual: NVIDIA's 357M NeMo encoder-decoder transformer over NanoCodec
tokens (364M on its model card), 12 languages (ar, de, en, es, fr, hi, it, ja, ko, pt, vi,
zh), no Polish, NVIDIA Open Model License. It does not clone: the checkpoint holds 5 fixed
voices (`voice.parameters["speaker_index"]`: 0 Aria, 1 Jason, 2 John, 3 Leo, 4 Sofia).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "nvidia/magpie_tts_multilingual_357m"
MODEL_REVISION = "446bff55e1fe3d3aa29c771574e7d2b0fa322990"
WEIGHTS = "magpie_tts_multilingual_357m.nemo"


@cache
def load_magpie(model_id, revision, checkpoint):
    """The model and the sampling parameters its checkpoint stores."""
    import torch
    from huggingface_hub import hf_hub_download
    from nemo.collections.tts.models import MagpieTTSModel

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = MagpieTTSModel.restore_from(checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision))
    return model.to(device).eval(), model.inference_parameters


def batch_magpie(spec, requests):
    """One audio per request, or the exception that take failed with. `do_tts` synthesizes
    one text per call; the batch call of the model samples every row from one random
    stream, so the takes run in a loop. `inference` overrides the checkpoint's sampling
    parameters (`temperature`, `topk`, `cfg_scale`, `max_decoder_steps`, ...)."""
    from dataclasses import replace

    model, parameters = load_magpie(spec["model_id"], spec["revision"], checkpoint_file(spec))
    model.inference_parameters = replace(parameters, **spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        # `do_tts` joins the chunks of a long text: one that stopped at `max_decoder_steps` cannot be observed.
        audio, length = model.do_tts(
            request.text,
            language=request.language,
            apply_TN=False,
            speaker_index=request.voice.parameters.get("speaker_index", 0),
        )
        return take("Magpie-TTS", audio[0, : int(length[0])].float().cpu().numpy(), model.output_sample_rate)

    return each(requests, generate)


def synthesize_magpie(spec, request):
    (audio,) = batch_magpie(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_magpie.batch = batch_magpie
