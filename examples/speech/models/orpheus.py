"""Orpheus-TTS 3B: Canopy Labs' 3.3B Llama speech model over the SNAC codec, run by vLLM (CUDA
only), English only (no Polish), Apache 2.0. It does not clone: it speaks in one of its preset
voices, the one `voice.parameters["voice"]` names ("tara" when it names none).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "canopylabs/orpheus-3b-0.1-ft"
MODEL_REVISION = "4206a56e5a68cf6cf96900a8a78acd3370c02eb6"
WEIGHTS = ["model-*.safetensors", "model.safetensors.index.json"]
FILES = [
    "config.json",
    "generation_config.json",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
]
CODEC_ID = "hubertsiuzdak/snac_24khz"
CODEC_REVISION = "d73ad176a12188fcf4f360ba3bf2c2fbbe8f58ec"
SAMPLE_RATE = 24000


@cache
def load_orpheus(model_id, revision, checkpoint):
    import asyncio
    import threading

    import torch
    from huggingface_hub import snapshot_download
    from orpheus_tts import OrpheusModel, decoder
    from snac import SNAC

    # The package loads the codec's `main` when imported; the pinned revision replaces it.
    decoder.model = SNAC.from_pretrained(CODEC_ID, revision=CODEC_REVISION).to(decoder.snac_device)
    if checkpoint is None:
        path = snapshot_download(model_id, revision=revision, allow_patterns=FILES + WEIGHTS)
    else:
        import os
        import tempfile

        # vLLM loads a directory: the published one, with the checkpoint as its only weights file.
        published = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
        path = tempfile.mkdtemp()
        for name in FILES:
            os.symlink(f"{published}/{name}", f"{path}/{name}")
        os.symlink(checkpoint, f"{path}/model.safetensors")
    model = OrpheusModel(model_name=path, dtype=torch.bfloat16, tokenizer=path)
    # vLLM serves every request on the event loop of its first one, so one loop runs them all.
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, daemon=True).start()
    return model, loop


def batch_orpheus(spec, requests):
    """One audio per request, or the exception that take failed with. The requests go to vLLM
    together, which batches them; each samples from its own seed and ends on its own."""
    import asyncio
    import re
    import uuid

    import numpy as np
    from orpheus_tts.decoder import tokens_decoder_sync
    from vllm import SamplingParams

    model, loop = load_orpheus(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        temperature=0.6, top_p=0.8, max_tokens=1200, repetition_penalty=1.3, stop_token_ids=[49158]
    )
    settings.update(spec.get("inference", {}))

    async def generate(request):
        prompt = model._format_prompt(request.text, voice=request.voice.parameters.get("voice", "tara"))
        sampling = SamplingParams(seed=request.seed, **settings)
        async for result in model.engine.generate(
            prompt=prompt, sampling_params=sampling, request_id=uuid.uuid4().hex
        ):
            output = result.outputs[0]
        return output

    async def generate_all():
        return await asyncio.gather(*map(generate, requests), return_exceptions=True)

    def decode(output):
        if isinstance(output, BaseException):
            raise output
        tokens = re.findall(r"<custom_token_\d+>", output.text)
        pcm = np.frombuffer(b"".join(tokens_decoder_sync(iter(tokens))), dtype=np.int16)
        return take("Orpheus", pcm / 32768, SAMPLE_RATE, capped=output.finish_reason == "length")

    return each(asyncio.run_coroutine_threadsafe(generate_all(), loop).result(), decode)


def synthesize_orpheus(spec, request):
    (audio,) = batch_orpheus(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_orpheus.batch = batch_orpheus
