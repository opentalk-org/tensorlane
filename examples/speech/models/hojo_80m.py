"""Hojo-TTS-Light 80M: HojoAI's 167M ONNX model (89.4M language model, 20.3M codec encoder,
45.0M decoder, 12.0M speaker encoder) at 24 kHz, Chinese and English (no Polish), Apache 2.0,
clones the voice of a reference recording and its transcript.

Status: run against the weights on CUDA with numpy 2.5.4 (upstream asks for numpy below 2):
3.7 s per take, 12% word error rate on 24 takes. Sentences transcribe at 2%; a text of one
or two words is sometimes said twice or followed by the end of the reference. A transcript
in capitals gives the same audio as one in sentence case.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.hojo_40m import hojo_model, hojo_takes

MODEL_ID = "HojoAI/Hojo-TTS-Light"
MODEL_REVISION = "d9c02af95496b6363b44944326d71491ab8905b0"
WEIGHTS = "Hojo-TTS-Light-llm.onnx"


@cache
def load_hojo_80m(model_id, revision, checkpoint):
    model = hojo_model("Hojo-TTS-Light-80M", model_id, revision, checkpoint)
    model._encode_ref_codes = cache(model._encode_ref_codes)
    model._encode_speaker = cache(model._encode_speaker)
    if model.lm.get_providers()[0] == "CUDAExecutionProvider":
        # The sampler is a function of the runtime's file, which is no module to import.
        sample = type(model).generate.__globals__["_sample_next_token"]
        model._generate_coarse_tokens = _tokens_on_gpu(model, sample)
    return model


def _tokens_on_gpu(model, sample):
    """The runtime's `_generate_coarse_tokens` with the language model's cache left on the
    GPU: the runtime copies it to numpy and back for every token, 13 ms a token against 7."""
    import numpy as np

    outputs = [output.name for output in model.lm.get_outputs()]
    cache_at = model._lm_past_start
    cache_inputs = [
        f"past_key_values.{layer}.{part}" for layer in range(model.num_layers) for part in ("key", "value")
    ]

    def step(token_ids, position, cached):
        binding = model.lm.io_binding()
        binding.bind_cpu_input("inputs_embeds", model.token_embedding[token_ids].astype(np.float32))
        positions = np.arange(position, position + token_ids.shape[1], dtype=np.int64)[None, :]
        binding.bind_cpu_input("position_ids", positions)
        for at, name in enumerate(cache_inputs):
            if cached is None:
                binding.bind_cpu_input(name, np.zeros((1, 1, 0, 128), dtype=np.float32))
            else:
                binding.bind_ortvalue_input(name, cached[at])
        for at, name in enumerate(outputs):
            binding.bind_output(name, "cuda" if at >= cache_at else "cpu")
        model.lm.run_with_iobinding(binding)
        made = binding.get_outputs()
        return made[model._lm_logits_index].numpy(), made[model._lm_hidden_index].numpy(), made[cache_at:]

    def generate(input_ids, *, max_new_tokens, min_new_tokens, **sampling):
        length = input_ids.shape[1]
        logits, hidden, cached = step(input_ids, 0, None)
        hidden_states, generated = [hidden], []
        while True:
            token = sample(logits[0, -1], generated_ids=generated, **sampling)
            generated.append(token)
            ended = len(generated) >= min_new_tokens and token == model.speech_end_id
            if ended or len(generated) >= max_new_tokens:
                break
            logits, hidden, cached = step(np.array([[token]]), length + len(generated) - 1, cached)
            hidden_states.append(hidden)
        return np.array(generated, dtype=np.int64), np.concatenate(hidden_states, axis=1)

    return generate


def batch_hojo_80m(spec, requests):
    """One audio per request, or the exception that take failed with. The runtime generates
    one utterance per call, so the takes run in a loop."""
    model = load_hojo_80m(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return hojo_takes(
        "Hojo-TTS-Light 80M",
        model,
        spec,
        requests,
        lambda request: dict(
            prompt_speech=str(request.voice.reference_audio), prompt_text=request.voice.reference_text
        ),
    )


def synthesize_hojo_80m(spec, request):
    (audio,) = batch_hojo_80m(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_hojo_80m.batch = batch_hojo_80m
