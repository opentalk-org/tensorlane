"""Voxtral 4B TTS: Mistral's 4B flow-matching model on a Ministral 3B language model, run
in vLLM-Omni; 9 languages (en, fr, es, pt, it, nl, de, ar, hi), no Polish, CC-BY-NC 4.0.
The published weights hold no audio encoder, so they cannot clone: a voice is one of the
20 presets of the repository, chosen with `voice.parameters["voice"]`.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "mistralai/Voxtral-4B-TTS-2603"
MODEL_REVISION = "b81be46c3777f88621676791b512bb01dc1cb970"
WEIGHTS = "consolidated.safetensors"
SAMPLE_RATE, FRAME_RATE = 24000, 12.5


@cache
def load_voxtral(model_id, revision, checkpoint):
    import importlib.resources
    import os
    import tempfile

    from huggingface_hub import snapshot_download
    from mistral_common.tokens.tokenizers.mistral import MistralTokenizer
    from vllm_omni.entrypoints.omni import Omni

    path = snapshot_download(model_id, revision=revision)
    if checkpoint is not None:
        # The engine's stage processes read the weights file of the model directory.
        published, path = path, tempfile.mkdtemp()
        for name in os.listdir(published):
            os.symlink(checkpoint if name == WEIGHTS else f"{published}/{name}", f"{path}/{name}")
    config = importlib.resources.files("vllm_omni") / "deploy" / "voxtral_tts.yaml"
    tokenizer = MistralTokenizer.from_file(f"{path}/tekken.json").instruct_tokenizer
    return Omni(model=path, deploy_config=str(config)), tokenizer


def batch_voxtral(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes a
    list of prompts, but one seed for all of them, and raises for all of them when one
    fails, so the takes run in a loop. A take's seed reaches the token samplers only: the
    engine draws the flow-matching noise from its own process's generator, which no
    request parameter seeds."""
    import copy

    from mistral_common.protocol.speech.request import SpeechRequest

    omni, tokenizer = load_voxtral(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_tokens=2048, cfg_alpha=1.2)
    settings.update(spec.get("inference", {}))

    def generate(request):
        voice = request.voice.parameters.get("voice", "casual_male")
        prompt = {
            "prompt_token_ids": tokenizer.encode_speech_request(
                SpeechRequest(input=request.text, voice=voice)
            ).tokens,
            "additional_information": {"voice": [voice]},
        }
        stages = copy.deepcopy(list(omni.default_sampling_params_list))
        for stage in stages:
            stage.max_tokens, stage.seed = settings["max_tokens"], request.seed
        stages[0].extra_args = {"cfg_alpha": settings["cfg_alpha"]}
        (output,) = omni.generate([prompt], stages, use_tqdm=False)
        samples = output.multimodal_output["audio"].float().cpu().numpy()
        # The language model emits one audio frame per token.
        capped = len(samples) >= (settings["max_tokens"] - 1) * SAMPLE_RATE / FRAME_RATE
        return take("Voxtral", samples, SAMPLE_RATE, capped=capped)

    return each(requests, generate)


def synthesize_voxtral(spec, request):
    (audio,) = batch_voxtral(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_voxtral.batch = batch_voxtral
