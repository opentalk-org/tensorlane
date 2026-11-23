"""Parler-TTS Mini v1: Hugging Face's 878M text-described speech model over a 44.1 kHz DAC codec,
English only (no Polish), Apache 2.0. It does not clone: the voice is the one that the text
`voice.parameters["voice"]` describes (a neutral narrator when there is none).

Status: run on CUDA (RTX 5090, bfloat16): 102 takes in batches of 16 in 238 s beside other jobs,
15.3 GB of GPU memory at the peak, 10.3% word error rate: the model stops some takes before their
last sentence and adds words to one-word texts, alone as in a batch.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "parler-tts/parler-tts-mini-v1"
MODEL_REVISION = "0392b9451a601e528fd863bbb0598431fee810d9"
WEIGHTS = "model.safetensors"
DESCRIPTION = (
    "A speaker delivers a neutral speech with a moderate speed and pitch. The recording is of very "
    "high quality, with the speaker's voice sounding clear and very close up."
)
# Samples per codec frame.
HOP = 512
# Takes generated together.
ROWS = 16


@cache
def load_parler(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from parler_tts import ParlerTTSForConditionalGeneration
    from transformers import AutoTokenizer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    model = ParlerTTSForConditionalGeneration.from_pretrained(path)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    # bfloat16 as in upstream's inference tips: half the memory of the cache of 16 takes.
    dtype = torch.bfloat16 if device == "cuda" else torch.float32
    return model.to(device, dtype=dtype).eval(), AutoTokenizer.from_pretrained(path, padding_side="left")


def batch_parler(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes
    generate as one padded batch, as upstream's batch example does, each take sampling from
    its own seed's stream. A batch that fails runs its takes one by one."""
    model, tokenizer = load_parler(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(do_sample=True, temperature=1.0, max_length=2580)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    # Texts of similar length generate together: a group stops when its longest take does.
    order = sorted(range(len(requests)), key=lambda at: len(requests[at].text))
    for group in (order[at : at + ROWS] for at in range(0, len(order), ROWS)):
        takes = _takes(model, tokenizer, [requests[at] for at in group], settings)
        for at, output in zip(group, takes, strict=True):
            outputs[at] = output
    return outputs


def _takes(model, tokenizer, requests, settings):
    try:
        return _generate(model, tokenizer, requests, settings)
    except Exception as error:
        # A failure of the device is raised: every later call in this process fails too.
        if "cuda" in str(error).lower():
            raise
        if len(requests) == 1:
            return [error]
        return [_takes(model, tokenizer, [request], settings)[0] for request in requests]


def _generate(model, tokenizer, requests, settings):
    from unittest.mock import patch

    import torch

    descriptions = tokenizer(
        [request.voice.parameters.get("voice", DESCRIPTION) for request in requests],
        return_tensors="pt",
        padding=True,
    )
    prompts = tokenizer([request.text for request in requests], return_tensors="pt", padding=True)
    codebooks = model.decoder.num_codebooks
    sampler = _sampler(
        [request.seed for request in requests], codebooks, settings["max_length"], model.device
    )
    with patch.object(torch, "multinomial", sampler):
        generation = model.generate(
            input_ids=descriptions.input_ids.to(model.device),
            attention_mask=descriptions.attention_mask.to(model.device),
            prompt_input_ids=prompts.input_ids.to(model.device),
            prompt_attention_mask=prompts.attention_mask.to(model.device),
            return_dict_in_generate=True,
            **settings,
        )
    # The delay between codebooks takes one step per codebook out of `max_length`.
    frame_cap = settings["max_length"] - codebooks
    outputs = []
    for row, length in enumerate(generation.audios_length):
        # A take without one valid frame comes back as a single zero sample.
        length = length if length > 1 else 0
        samples = generation.sequences[row, :length].float().cpu().numpy()
        outputs.append(
            take("Parler-TTS", samples, model.config.sampling_rate, capped=length >= (frame_cap - 1) * HOP)
        )
    return outputs


def _sampler(seeds, codebooks, steps, device):
    """`torch.multinomial` for a batch whose takes each draw from their own stream: a take
    is `codebooks` rows, and its draws do not depend on its batch."""
    import torch

    uniform = torch.cat(
        [
            torch.rand(
                (codebooks, steps),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(seed),
            )
            for seed in seeds
        ]
    )
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        cumulative = probabilities.double().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:]
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def synthesize_parler(spec, request):
    (audio,) = batch_parler(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_parler.batch = batch_parler
