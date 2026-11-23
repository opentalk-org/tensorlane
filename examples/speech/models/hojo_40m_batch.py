"""Hojo-TTS-Light 40M (`hojo_40m.py`: the model, its 15 fixed voices, its settings) with the
takes of a batch side by side. The language model's graph has no attention mask, so texts of
different lengths cannot share one call; instead each take runs the runtime's steps in its own
thread, with its own random generator and the model's cache left on the GPU. The runtime's
`generate`, which `hojo_40m.py` calls, seeds numpy's global generator and so speaks one take
at a time. A take here has the samples `hojo_40m.py` gives for the same seed.

Status: run against the weights on CUDA: 16 takes in one batch in 37 s with the load, 7.8% word
error rate on them.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.hojo_40m import MODEL_ID, MODEL_REVISION, WEIGHTS, hojo_model
from examples.speech.models.side_by_side import side_by_side
from examples.speech.models.takes import take

__all__ = ["MODEL_ID", "MODEL_REVISION", "WEIGHTS", "synthesize_hojo_40m_batch"]


@cache
def load_hojo_40m_batch(model_id, revision, checkpoint):
    """The runtime and the functions of its file, which is no module to import."""
    model = hojo_model("Hojo-TTS-Light-40M", model_id, revision, checkpoint)
    return model, type(model).generate.__globals__


def _sample(logits, generated, random, temperature, top_p, repetition_penalty):
    """The runtime's `sample_next_token`, drawing from `random` instead of numpy's global generator."""
    import numpy as np

    row = logits.astype(np.float32).copy()
    if repetition_penalty != 1.0 and generated:
        for token in set(generated):
            row[token] = (
                row[token] / repetition_penalty if row[token] > 0 else row[token] * repetition_penalty
            )
    if temperature <= 0.0:
        return int(row.argmax())
    row = row / temperature
    probabilities = np.exp(row - row.max())
    probabilities = probabilities / probabilities.sum()
    if top_p < 1.0:
        order = np.argsort(probabilities)[::-1]
        beyond = np.cumsum(probabilities[order]) > top_p
        if beyond.any():
            kept = np.zeros_like(probabilities, dtype=bool)
            kept[order[: int(np.argmax(beyond)) + 1]] = True
            probabilities = np.where(kept, probabilities, 0.0)
            probabilities = probabilities / probabilities.sum()
    return int(random.choice(len(probabilities), p=probabilities))


def _tokens(model, runtime, input_ids, speaker_embeds, random, max_new_tokens, min_new_tokens, **sampling):
    """The runtime's `_generate_coarse_tokens` for one take: its tokens and hidden states."""
    import numpy as np

    outputs = [output.name for output in model.lm.get_outputs()]
    cache_at = model._lm_past_start
    on_gpu = model.lm.get_providers()[0] == "CUDAExecutionProvider"

    def step(embeddings, position, cached):
        binding = model.lm.io_binding()
        binding.bind_cpu_input("inputs_embeds", embeddings)
        positions = np.arange(position, position + embeddings.shape[1], dtype=np.int64)[None, :]
        binding.bind_cpu_input("position_ids", positions)
        for at, (name, nothing) in enumerate(runtime["empty_lm_past"](model.num_layers).items()):
            if cached is None:
                binding.bind_cpu_input(name, nothing)
            else:
                binding.bind_ortvalue_input(name, cached[at])
        for at, name in enumerate(outputs):
            binding.bind_output(name, "cuda" if on_gpu and at >= cache_at else "cpu")
        model.lm.run_with_iobinding(binding)
        made = binding.get_outputs()
        return made[model._lm_logits_index].numpy(), made[model._lm_hidden_index].numpy(), made[cache_at:]

    prompt = model._prepare_inputs_embeds(input_ids, speaker_embeds=speaker_embeds, inject_speaker=True)
    logits, hidden, cached = step(prompt, 0, None)
    hidden_states, generated = [hidden], []
    while True:
        token = _sample(logits[0, -1], generated, random, **sampling)
        generated.append(token)
        ended = len(generated) >= min_new_tokens and token == model.speech_end_id
        if ended or len(generated) >= max_new_tokens:
            break
        embedding = model._prepare_inputs_embeds(np.array([[token]], dtype=np.int64))
        logits, hidden, cached = step(embedding, input_ids.shape[1] + len(generated) - 1, cached)
        hidden_states.append(hidden)
    return np.array(generated, dtype=np.int64), np.concatenate(hidden_states, axis=1)


def _speak(model, runtime, text, voice, seed, settings):
    """The runtime's `generate` for one take, with the generator `numpy.random.seed(seed)` gives."""
    import numpy as np

    prompt = runtime["build_speaker_prompt"](text)
    input_ids = model.tokenizer(prompt, add_special_tokens=True, return_tensors="np")["input_ids"]
    input_ids = input_ids.astype(np.int64)
    generated, hidden = _tokens(
        model,
        runtime,
        input_ids,
        model.voices.get_speaker_embeds(voice),
        np.random.RandomState(seed),
        **settings,
    )
    bits = model._bits_from_coarse(input_ids, generated, hidden, model.voices.get_speaker_vec(voice))
    magnitude, phase = model.codec_decode.run(None, {"bits": bits})
    return runtime["wav_from_mag_phase"](magnitude, phase, model.istft)


def batch_hojo_40m_batch(spec, requests):
    """One audio per request, or the exception that take failed with."""
    model, runtime = load_hojo_40m_batch(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        max_new_tokens=2048, min_new_tokens=10, temperature=0.8, top_p=0.95, repetition_penalty=1.1
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        voice = request.voice.parameters.get("voice", "hojo_en_m_02")
        samples = _speak(model, runtime, request.text, voice, request.seed, settings)
        # One token is one hop, so a full budget of tokens is the cap.
        capped = len(samples) >= settings["max_new_tokens"] * model.istft.hop_length
        return take("Hojo-TTS-Light 40M", samples, model.sample_rate, capped=capped)

    return side_by_side(requests, generate)


def synthesize_hojo_40m_batch(spec, request):
    (audio,) = batch_hojo_40m_batch(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_hojo_40m_batch.batch = batch_hojo_40m_batch
