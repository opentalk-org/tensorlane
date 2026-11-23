"""LFM2.5-Audio 1.5B: Liquid AI's 1.5B speech and text model, used here for speech synthesis
only. English only (no Polish), LFM Open License v1.0. It does not clone voices:
`voice.parameters["voice"]` names one of its four fixed voices (`US female`, `US male`,
`UK female`, `UK male`).

Status: run on CUDA with the voices `US female`, `US male` and `UK female`: 16 takes, none
failed, 5.3 s per take beside other jobs, 6.8 GB of GPU memory; word error rate 11.6% (0 on
sentences without digits).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "LiquidAI/LFM2.5-Audio-1.5B"
MODEL_REVISION = "c362a0625dfe45aa588dce5f0ada28a7e5707628"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 24000
# The audio of a reply ends with a frame of this code in every codebook.
END_OF_AUDIO = 2048


@cache
def load_lfm2_audio(model_id, revision, checkpoint):
    import torch
    from liquid_audio import LFM2AudioModel, LFM2AudioProcessor

    device = "cuda" if torch.cuda.is_available() else "cpu"
    processor = LFM2AudioProcessor.from_pretrained(model_id, revision=revision, device=device).eval()
    model = LFM2AudioModel.from_pretrained(model_id, revision=revision, device=device).eval()
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return model, processor


def batch_lfm2_audio(spec, requests):
    """One audio per request, or the exception that take failed with. `generate_sequential`
    continues one conversation per call, so the takes run in a loop."""
    model, processor = load_lfm2_audio(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=512, audio_temperature=0.8, audio_top_k=64)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import torch
        from liquid_audio import ChatState

        chat = ChatState(processor)
        chat.new_turn("system")
        chat.add_text(f"Perform TTS. Use the {request.voice.parameters.get('voice', 'US female')} voice.")
        chat.end_turn()
        chat.new_turn("user")
        chat.add_text(request.text)
        chat.end_turn()
        chat.new_turn("assistant")
        seed_torch(request.seed)
        frames = [token for token in model.generate_sequential(**chat, **settings) if token.numel() > 1]
        # A take that spent `max_new_tokens` stops without the closing frame.
        capped = bool(frames) and int(frames[-1][0]) != END_OF_AUDIO
        samples = []
        if len(frames) > 1 and not capped:
            samples = processor.decode(torch.stack(frames[:-1], 1).unsqueeze(0))[0].float().cpu().numpy()
        return take("LFM2.5-Audio", samples, SAMPLE_RATE, capped=capped)

    return each(requests, generate)


def synthesize_lfm2_audio(spec, request):
    (audio,) = batch_lfm2_audio(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_lfm2_audio.batch = batch_lfm2_audio
