"""F5-TTS v1 Base: SWivid's 330M flow-matching model with the Vocos vocoder, 24 kHz, Chinese
and English, no Polish, CC-BY-NC 4.0. It clones the voice of a reference recording and its
transcript.

Status: run on CUDA (RTX 5090), English: 1.3 s per take after a 12 s first take, 0% WER on
16 takes by the benchmark's ASR. The duration of
a take follows the speaking rate of the reference, so two-word texts come out under a second.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "SWivid/F5-TTS"
MODEL_REVISION = "84e5a410d9cead4de2f847e7c9369a6440bdfaca"
WEIGHTS = "F5TTS_v1_Base/model_1250000.safetensors"
VOCODER = ("charactr/vocos-mel-24khz", "0feb3fdd929bcd6649e0e7c5a688cf7dd012ef21")


@cache
def load_f5tts(model_id, revision, checkpoint):
    """The model with the package's `infer_process` and `seed_everything`."""
    import torch
    from f5_tts.api import F5TTS
    from f5_tts.infer.utils_infer import infer_process
    from f5_tts.model.utils import seed_everything
    from huggingface_hub import hf_hub_download, snapshot_download

    model = F5TTS(
        model="F5TTS_v1_Base",
        ckpt_file=checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision),
        vocoder_local_path=snapshot_download(VOCODER[0], revision=VOCODER[1]),
        device="cuda" if torch.cuda.is_available() else "cpu",
    )
    return model, infer_process, seed_everything


def batch_f5tts(spec, requests):
    """One audio per request, or the exception that take failed with. `infer_process` takes
    one text per call, so the takes run in a loop."""
    model, infer_process, seed_everything = load_f5tts(
        spec["model_id"], spec["revision"], checkpoint_file(spec)
    )
    settings = dict(nfe_step=32, cfg_strength=2, sway_sampling_coef=-1, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        voice = request.voice
        seed_everything(request.seed)
        # `F5TTS.infer` first cuts a recording over 12 s, and the transcript of the whole
        # recording then sets a wrong speaking rate: `infer_process` gets the recording as it
        # is, and the transcript ended as `infer` ends it.
        transcript = voice.reference_text
        if transcript.isupper():
            # The model reads a transcript in capitals badly: it then speaks the end of the
            # reference at the start of the take (27% WER against 0% in sentence case).
            transcript = transcript[0] + transcript[1:].lower()
        if not transcript.endswith((". ", "。")):
            transcript += " " if transcript.endswith(".") else ". "
        # The take lasts as long as `infer_process` computes from the two texts: it has no cap to reach.
        samples, rate, _ = infer_process(
            str(voice.reference_audio),
            transcript,
            request.text,
            model.ema_model,
            model.vocoder,
            model.mel_spec_type,
            device=model.device,
            **settings,
        )
        return take("F5-TTS", [] if samples is None else samples, rate)

    return each(requests, generate)


def synthesize_f5tts(spec, request):
    (audio,) = batch_f5tts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_f5tts.batch = batch_f5tts
