"""MeloTTS: MyShell's ~52M VITS model, one checkpoint per language (this one English; Spanish,
French, Chinese, Japanese and Korean are separate repositories), no Polish, MIT. It does
not clone: the checkpoint holds fixed voices (`voice.parameters["voice"]`, `EN-US` by default).

Status: run against the weights on CUDA: 0.12 s per take, 4.0% word error rate on 102 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "myshell-ai/MeloTTS-English"
MODEL_REVISION = "bb4fb7346d566d277ba8c8c7dbfdf6786139b8ef"
WEIGHTS = "checkpoint.pth"


@cache
def load_melotts(model_id, revision, checkpoint):
    import nltk
    import torch
    from huggingface_hub import snapshot_download
    from melo.api import TTS

    # g2p_en, MeloTTS's English phonemizer, fetches only the tagger that NLTK before 3.9 reads.
    nltk.download("averaged_perceptron_tagger_eng", quiet=True)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    return TTS("EN", device, config_path=f"{path}/config.json", ckpt_path=checkpoint or f"{path}/{WEIGHTS}")


def batch_melotts(spec, requests):
    """One audio per request, or the exception that take failed with. MeloTTS synthesizes
    one sentence per call, so the takes run in a loop. It is not autoregressive: no take
    stops at a cap."""
    model = load_melotts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(sdp_ratio=0.2, noise_scale=0.6, noise_scale_w=0.8, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        speaker = model.hps.data.spk2id[request.voice.parameters.get("voice", "EN-US")]
        samples = model.tts_to_file(request.text, speaker, output_path=None, quiet=True, **settings)
        return take("MeloTTS", samples, model.hps.data.sampling_rate)

    return each(requests, generate)


def synthesize_melotts(spec, request):
    (audio,) = batch_melotts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_melotts.batch = batch_melotts
