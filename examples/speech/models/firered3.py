"""FireRedTTS3 (base): FireRedTeam's 2.12B model, a Qwen3 backbone with a flow-matching head
over RedAE latents, 24 languages (Polish and English included), Apache 2.0. It clones the
voice of a reference recording and its transcript. Its code runs on CUDA only.

Status: run on CUDA (RTX 5090), Polish and English, with the flow head uncompiled: 6.8 s per
take, 14 GB of GPU memory. With the flow head compiled, as here, 4 takes took 2.6 to 3.6 s each.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, take

MODEL_ID = "FireRedTeam/FireRedTTS3"
MODEL_REVISION = "dcf1bdcd1b8b25b382fa84c3e34eb82e3054a610"
WEIGHTS = "fireredtts3_base/model.safetensors"
FILES = ["fireredtts3_base/*", "redae/*", "campp/*", "text_tokenizer/*"]
CODE = ("FireRedTeam/FireRedTTS3", "7a1f3a7282ff184cc1c7f070556baaf5f08b5216")
LANGUAGES = {"pl": "Polish", "en": "English"}


@cache
def load_firered3(model_id, revision, checkpoint):
    """The model and `torchaudio.load`, which reads its reference recordings."""
    import sys

    import torch
    import torchaudio
    from huggingface_hub import snapshot_download

    sys.path.insert(0, checkout(*CODE))
    from fireredtts3.core import FireRedTTS3

    model = FireRedTTS3(
        snapshot_download(model_id, revision=revision, allow_patterns=FILES), use_fasttext=False
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.tts_core.load_state_dict(load_file(checkpoint))
    # The flow head runs 10 times per 160 ms of audio on one fixed shape: replayed as a CUDA
    # graph a call takes 3 ms, where its Python takes 15.
    model.tts_core.dit = torch.compile(model.tts_core.dit, mode="reduce-overhead")
    return model, torchaudio.load


def batch_firered3(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes one
    text per call, so the takes run in a loop."""
    model, load_audio = load_firered3(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(stop_threshold=0.5, n_timesteps=10, inference_cfg=2.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        voice = request.voice
        prompt, prompt_rate = load_audio(str(voice.reference_audio))
        # `generate` joins sentences that each stop at 400 patches without saying so: the cap
        # cannot be observed.
        samples, rate = model.generate(
            text=request.text,
            language=LANGUAGES.get(request.language, request.language),
            prompt_text=voice.reference_text,
            prompt_audio=prompt,
            prompt_audio_sr=prompt_rate,
            seed=request.seed,
            **settings,
        )
        return take("FireRedTTS3", samples.cpu().numpy(), rate)

    return each(requests, generate)


def synthesize_firered3(spec, request):
    (audio,) = batch_firered3(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_firered3.batch = batch_firered3
