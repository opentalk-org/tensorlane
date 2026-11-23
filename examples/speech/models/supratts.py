"""SupraTTS 0.1 Beta: a 29.6M Glow-TTS with a stochastic duration predictor and a 13.9M
HiFi-GAN vocoder (43.5M together), built on Coqui TTS, 22.05 kHz, English only (no Polish),
MIT. It has one fixed LJSpeech voice and does not clone: a request's voice is ignored.

Status: run on CUDA (RTX 5090): 0.2 s per take after a 15 s first call, 2.2 GB of GPU memory,
1.0% word error rate on its 34 built-in takes. The phonemizer runs the `espeak-ng` program.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "SupraLabs/SupraTTS-0.1-Beta"
MODEL_REVISION = "8b53779a46d12966d2bfab452093f0b928552a20"
WEIGHTS = "model.pth"
FILES = ["infer_v2.py", "config.json", WEIGHTS, "vocoder_config.json", "vocoder.pth"]


@cache
def load_supratts(model_id, revision, checkpoint):
    import sys

    import torch
    from huggingface_hub import snapshot_download
    from TTS.config import load_config
    from TTS.tts.configs.glow_tts_config import GlowTTSConfig
    from TTS.tts.utils.text.tokenizer import TTSTokenizer
    from TTS.utils.audio import AudioProcessor
    from TTS.vocoder.models import setup_model

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    sys.path.insert(0, path)
    from infer_v2 import FlareGlowTTS

    config = GlowTTSConfig()
    config.load_json(f"{path}/config.json")
    # The published empty `model_args` hides `num_chars` from Coqui TTS 0.27.
    config.model_args = None
    processor = AudioProcessor(**config.audio)
    tokenizer, config = TTSTokenizer.init_from_config(config)
    model = FlareGlowTTS(config, processor, tokenizer=tokenizer)
    model.load_checkpoint(config, checkpoint or f"{path}/{WEIGHTS}", eval=True)
    vocoder_config = load_config(f"{path}/vocoder_config.json")
    vocoder = setup_model(vocoder_config)
    vocoder.load_checkpoint(vocoder_config, f"{path}/vocoder.pth", eval=True)
    return tokenizer, model.to(device).eval(), vocoder.to(device).eval(), processor.sample_rate


def batch_supratts(spec, requests):
    """One audio per request, or the exception that take failed with. The published inference
    runs one text per call, so the takes run in a loop."""
    import torch

    tokenizer, model, vocoder, sample_rate = load_supratts(
        spec["model_id"], spec["revision"], checkpoint_file(spec)
    )
    settings = dict(inference_noise_scale=0.333, noise_scale_dp=0.8, length_scale=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        for name, value in settings.items():
            setattr(model, name, value)
        ids = torch.LongTensor(tokenizer.text_to_ids(request.text))[None].to(model.device)
        with torch.inference_mode():
            lengths = torch.LongTensor([ids.shape[1]]).to(model.device)
            mel = model.inference(ids, aux_input={"x_lengths": lengths})["model_outputs"].transpose(1, 2)
            samples = vocoder.inference(mel).float().cpu().numpy()
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("SupraTTS", samples, sample_rate)

    return each(requests, generate)


def synthesize_supratts(spec, request):
    (audio,) = batch_supratts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_supratts.batch = batch_supratts
