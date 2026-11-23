"""DramaBox: Resemble AI's expressive dialogue model, a fine-tune of the 3.3B audio half of
LTX-2.3 with a Gemma 3 12B prompt encoder, 48 kHz, English only, no Polish, LTX-2 Community
License (non-commercial). It clones the voice of a reference recording (no transcript used);
without one the prompt alone decides the voice.

Status: run on CUDA (bfloat16), English: 136 takes in 712 s beside another job on the GPU
(2.7 s for a 3.5 s take to 10 s for a 44 s one with the GPU to itself), 12.6 GB of GPU memory,
18% word error rate (8% on the 96 takes of ordinary sentences): a take lasts as long as the
server estimates from its text, and the model fills spare time with repeated or invented words.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, take

MODEL_ID = "ResembleAI/Dramabox"
MODEL_REVISION = "404f967f653fa1170dc15a9d1ddd3fdb9a0a842d"
WEIGHTS = "dramabox-dit-v1.safetensors"
COMPONENTS = "dramabox-audio-components.safetensors"
ENCODER = ("unsloth/gemma-3-12b-it-bnb-4bit", "826e729dbaeea4ecb143738eed2bcf3539ebf7bf")
CODE = ("resemble-ai/DramaBox", "b6120855f60c22c4a795a3e6e1f3abc4f13c0d55")
PROMPT = 'A person speaks clearly, "{}"'
# Encoded prompts kept on the GPU, 12 MB each.
KNOWN_PROMPTS = 64


@cache
def load_dramabox(model_id, revision, checkpoint):
    import sys
    from unittest.mock import patch

    import torch
    from huggingface_hub import snapshot_download

    sys.path.insert(0, f"{checkout(*CODE)}/src")
    import inference_server

    build = inference_server.PromptEncoder

    def parked(*args, **settings):
        encoder = build(*args, **settings)
        encoder.gemma = _host(encoder._warm_text_encoder.model)
        _place(encoder.gemma)
        torch.cuda.empty_cache()
        return encoder

    path = snapshot_download(model_id, revision=revision, allow_patterns=[WEIGHTS, COMPONENTS])
    # The server loads Gemma, then the transformer: Gemma leaves the GPU in between.
    with patch.object(inference_server, "PromptEncoder", parked):
        server = inference_server.TTSServer(
            checkpoint=checkpoint or f"{path}/{WEIGHTS}",
            full_checkpoint=f"{path}/{COMPONENTS}",
            gemma_root=snapshot_download(ENCODER[0], revision=ENCODER[1]),
            device="cuda" if torch.cuda.is_available() else "cpu",
            compile_model=False,
        )
    server._prompt_encoder = _Prompts(server)
    # Every take is guided away from this prompt.
    server._prompt_encoder([inference_server.DEFAULT_NEG])
    return server


def _host(module):
    """A module's weights, each with a copy in host memory that stays there."""
    return [(weight, weight.data.cpu()) for weight in (*module.parameters(), *module.buffers())]


def _place(weights, device=None):
    """Puts the weights on a device, or back on their host copies: that frees the device
    without copying anything."""
    for weight, host in weights:
        weight.data = host if device is None else host.to(device)


class _Prompts:
    """The server's prompt encoder, each prompt encoded once. Gemma (8 GB) and the transformer
    (7 GB) take turns on the GPU: Gemma is there only while it encodes prompts not seen yet."""

    def __init__(self, server):
        self.device = server.device
        self.encode = server._prompt_encoder
        self.transformer = _host(server._velocity_model)
        self.known = {}

    def __call__(self, prompts, **_):
        import torch

        if len(self.known) > KNOWN_PROMPTS:
            self.known.clear()
        missing = [prompt for prompt in dict.fromkeys(prompts) if prompt not in self.known]
        if missing:
            _place(self.transformer)
            _place(self.encode.gemma, self.device)
            try:
                with torch.inference_mode():
                    # One at a time: a prompt's hidden states are 0.4 GB until they are reduced.
                    for prompt in missing:
                        (self.known[prompt],) = self.encode([prompt])
            finally:
                _place(self.encode.gemma)
                torch.cuda.empty_cache()
                _place(self.transformer, self.device)
        return [self.known[prompt] for prompt in prompts]


def batch_dramabox(spec, requests):
    """One audio per request, or the exception that take failed with. The server generates
    one prompt per call, so the takes run in a loop."""
    import tempfile

    import soundfile

    server = load_dramabox(spec["model_id"], spec["revision"], checkpoint_file(spec))
    # The settings of the server's README, which the leaderboard's runner uses too.
    # `denoise_ref` would fetch the RE-USE denoiser, a download nothing pins.
    settings = dict(cfg_scale=2.5, stg_scale=1.5, duration_multiplier=1.1, denoise_ref=False)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    # One turn of Gemma on the GPU for the whole call.
    server._prompt_encoder([PROMPT.format(request.text) for request in requests])

    def generate(request):
        reference = request.voice.reference_audio
        # The take lasts as long as the server estimates from the prompt: it has no cap to reach.
        with tempfile.NamedTemporaryFile(suffix=".wav") as output:
            server.generate_to_file(
                prompt=PROMPT.format(request.text),
                output=output.name,
                voice_ref=None if reference is None else str(reference),
                seed=request.seed,
                **settings,
            )
            samples, rate = soundfile.read(output.name, dtype="float32", always_2d=True)
        return take("DramaBox", samples.mean(axis=1), rate)

    outputs = each(requests, generate)
    for output in outputs:
        if isinstance(output, Exception) and "cuda" in str(output).lower():
            # The device failed, not the take.
            raise output
    return outputs


def synthesize_dramabox(spec, request):
    (audio,) = batch_dramabox(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dramabox.batch = batch_dramabox
