"""MiraTTS: Yatharth Sharma's 0.5B language model that writes BiCodec tokens, served by
lmdeploy's TurboMind and upsampled to 48 kHz, English (the model card adds Chinese), no
Polish. The code is MIT, the weights CC BY-NC-SA 4.0 on their model card. It clones the
voice of a reference recording (no transcript used) and needs a GPU.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "YatharthS/MiraTTS"
MODEL_REVISION = "ff750bd74e7b2a2d9313873d583df34a91ed7d8a"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 48000


@cache
def load_miratts(model_id, revision, checkpoint):
    """The model and lmdeploy's `GenerationConfig` class."""
    import ncodec.codec
    from huggingface_hub import snapshot_download
    from lmdeploy import GenerationConfig
    from mira.model import MiraTTS

    path = snapshot_download(model_id, revision=revision)
    # `TTSCodec` downloads its decoders from this repository, unpinned.
    ncodec.codec.snapshot_download = lambda _: path
    return MiraTTS(path if checkpoint is None else _with_weights(path, checkpoint)), GenerationConfig


def _with_weights(path, checkpoint):
    """The model directory, as links, with the checkpoint as its weights file: TurboMind loads a directory."""
    import os
    import tempfile

    directory = tempfile.mkdtemp()
    for name in os.listdir(path):
        os.symlink(checkpoint if name == WEIGHTS else os.path.join(path, name), os.path.join(directory, name))
    return directory


def batch_miratts(spec, requests):
    """One audio per request, or the exception that take failed with. The engine generates
    every take's tokens in one batch, each with its own seed and stop reason; the codec
    then decodes them one by one."""
    import torch

    model, config = load_miratts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        top_p=0.95, top_k=50, temperature=0.8, max_new_tokens=1024, repetition_penalty=1.2, min_p=0.05
    )
    settings.update(spec.get("inference", {}))
    outputs, contexts, prompts = [None] * len(requests), {}, {}
    for i, request in enumerate(requests):
        try:
            path = str(request.voice.reference_audio)
            if path not in contexts:
                contexts[path] = model.encode_audio(path)
            prompts[i] = model.codec.format_prompt(request.text, contexts[path], None)
        except Exception as error:
            outputs[i] = error
    responses = model.pipe(
        list(prompts.values()),
        gen_config=[config(random_seed=requests[i].seed, do_sample=True, **settings) for i in prompts],
        do_preprocess=False,
    )
    for i, response in zip(prompts, responses, strict=True):
        try:
            if response.finish_reason == "length":
                outputs[i] = take("MiraTTS", [], SAMPLE_RATE, capped=True)
            else:
                wav = model.codec.decode(response.text, contexts[str(requests[i].voice.reference_audio)])
                outputs[i] = take("MiraTTS", torch.as_tensor(wav).float().cpu().numpy(), SAMPLE_RATE)
        except Exception as error:
            outputs[i] = error
    return outputs


def synthesize_miratts(spec, request):
    (audio,) = batch_miratts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_miratts.batch = batch_miratts
