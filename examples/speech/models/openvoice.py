"""OpenVoice v2: MyShell's tone colour converter (about 100M parameters) over MeloTTS speech,
MIT. It clones the tone colour of a reference recording (no transcript used). The base speakers
cover English, Spanish, French, Chinese, Japanese and Korean: no Polish. This adapter pins the
English one.

Status: run on CUDA (RTX 5090), English: 0.25 s per take, 19 s to the first take with the
weights on disk, 1.9 GB of GPU memory, word error rate 0.007 on 24 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "myshell-ai/OpenVoiceV2"
MODEL_REVISION = "f36e7edfe1684461a8343844af60babc2efbb727"
WEIGHTS = "converter/checkpoint.pth"
# Per language: the MeloTTS language, its speaker, and the repository and revision of its weights.
BASES = {"en": ("EN", "EN-Default", "myshell-ai/MeloTTS-English", "bb4fb7346d566d277ba8c8c7dbfdf6786139b8ef")}


@cache
def load_openvoice(model_id, revision, checkpoint):
    import nltk
    import torch
    from huggingface_hub import snapshot_download
    from openvoice.api import ToneColorConverter

    # g2p_en, MeloTTS's English phonemizer, fetches only the tagger that NLTK before 3.9 reads.
    nltk.download("averaged_perceptron_tagger_eng", quiet=True)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(
        model_id, revision=revision, allow_patterns=["converter/*", "base_speakers/ses/*"]
    )
    converter = ToneColorConverter(f"{path}/converter/config.json", device=device)
    converter.load_ckpt(f"{path}/{WEIGHTS}" if checkpoint is None else checkpoint)
    return converter, path


@cache
def _base_speaker(language, path, device):
    """The MeloTTS model of a language, its speaker's id and that speaker's tone colour."""
    code, speaker, repo, revision = BASES[language]

    import torch
    from huggingface_hub import hf_hub_download
    from melo.api import TTS

    tts = TTS(
        code,
        device=device,
        config_path=hf_hub_download(repo, "config.json", revision=revision),
        ckpt_path=hf_hub_download(repo, "checkpoint.pth", revision=revision),
    )
    tone = torch.load(f"{path}/base_speakers/ses/{speaker.lower()}.pth", map_location=device)
    return tts, tts.hps.data.spk2id[speaker], tone


@cache
def _tone(converter, reference):
    """The tone colour of a reference recording."""
    return converter.extract_se(reference)


def batch_openvoice(spec, requests):
    """One audio per request, or the exception that take failed with. MeloTTS and the
    converter take one utterance per call, so the takes run in a loop."""
    import tempfile

    converter, path = load_openvoice(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(speed=1.0, sdp_ratio=0.2, noise_scale=0.6, noise_scale_w=0.8, tau=0.3)
    settings.update(spec.get("inference", {}))
    tau = settings.pop("tau")

    def generate(request):
        tts, speaker, tone = _base_speaker(request.language, path, converter.device)
        target = _tone(converter, str(request.voice.reference_audio))
        seed_torch(request.seed)
        tts.tts_to_file(request.text, speaker, f"{scratch}/base.wav", quiet=True, **settings)
        samples = converter.convert(f"{scratch}/base.wav", src_se=tone, tgt_se=target, tau=tau)
        # Neither model is autoregressive: there is no generation cap to reach.
        return take("OpenVoice", samples, converter.hps.data.sampling_rate)

    with tempfile.TemporaryDirectory() as scratch:
        outputs = each(requests, generate)
    for output in outputs:
        if isinstance(output, Exception) and "cuda" in str(output).lower():
            # The device failed, not the take.
            raise output
    return outputs


def synthesize_openvoice(spec, request):
    (audio,) = batch_openvoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_openvoice.batch = batch_openvoice
