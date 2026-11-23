"""Magpie-TTS Multilingual: NVIDIA's 357M NeMo encoder-decoder transformer over NanoCodec
tokens (364M on its model card), 12 languages (ar, de, en, es, fr, hi, it, ja, ko, pt, vi,
zh), no Polish, NVIDIA Open Model License. It does not clone: the checkpoint holds 5 fixed
voices, chosen by name with `voice.parameters["voice"]` (Aria, Jason, John, Leo, Sofia).

Status: run on CUDA with the voices Aria, Jason and Sofia: 16 takes in batches of 8 in 55 s
after a load of 55 s, none failed, 12 GB of GPU memory; word error rate 4.1% on them.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "nvidia/magpie_tts_multilingual_357m"
MODEL_REVISION = "446bff55e1fe3d3aa29c771574e7d2b0fa322990"
WEIGHTS = "magpie_tts_multilingual_357m.nemo"
# The checkpoint's speaker embeddings, in the model card's order.
VOICES = {"Aria": 0, "Jason": 1, "John": 2, "Leo": 3, "Sofia": 4}
# Takes generated together: 8 need 6.7 GB of GPU memory, 16 need 9.2 GB and are no faster per take.
ROWS = 8
# The GPU memory the process may hold. Every decoding step allocates longer tensors than the
# step before, which freed blocks cannot serve: without a limit the freed blocks fill the GPU.
MEMORY = 12 << 30


@cache
def load_magpie(model_id, revision, checkpoint):
    """The model and the sampling parameters its checkpoint stores."""
    import torch
    from huggingface_hub import hf_hub_download
    from nemo.collections.tts.models import MagpieTTSModel

    device = "cuda" if torch.cuda.is_available() else "cpu"
    if device == "cuda":
        torch.cuda.set_per_process_memory_fraction(MEMORY / torch.cuda.get_device_properties(0).total_memory)
    model = MagpieTTSModel.restore_from(checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision))
    return model.to(device).eval(), model.inference_parameters


def batch_magpie(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes
    whose texts split into as many chunks decode together, each drawing from its own seed.
    `inference` overrides the checkpoint's sampling parameters (`temperature`, `topk`,
    `cfg_scale`, `max_decoder_steps`, ...)."""
    from dataclasses import replace
    from itertools import groupby

    import torch
    from nemo.collections.tts.parts.utils.tts_dataset_utils import (
        chunk_text_for_inference,
        get_tokenizer_for_language,
    )

    model, parameters = load_magpie(spec["model_id"], spec["revision"], checkpoint_file(spec))
    model.inference_parameters = replace(parameters, **spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    chunks = {}
    for at, request in enumerate(requests):
        try:
            tokenizer = get_tokenizer_for_language(request.language, list(model.tokenizer.tokenizers))
            tokens, sizes, _ = chunk_text_for_inference(
                text=request.text,
                language=request.language,
                tokenizer_name=tokenizer,
                text_tokenizer=model.tokenizer,
                eos_token_id=model.eos_id,
            )
            chunks[at] = tokens, sizes, VOICES[request.voice.parameters.get("voice", "Aria")]
        except Exception as error:
            outputs[at] = error

    def run(group):
        try:
            with torch.no_grad():
                return _generate(model, [requests[at] for at in group], [chunks[at] for at in group])
        except Exception as error:
            if "cuda" in str(error).lower():
                # The device failed, not the take: every later call in this process fails too.
                raise
            # A batch fails as a whole: its takes run again one by one, and each keeps its own failure.
            return [error] if len(group) == 1 else [audio for at in group for audio in run([at])]

    def size(at):
        return len(chunks[at][0]), sum(chunks[at][1])

    # Texts of similar length decode together: a group runs until its longest take ends.
    for _, rows in groupby(
        sorted((at for at in chunks if outputs[at] is None), key=size), lambda at: size(at)[0]
    ):
        rows = list(rows)
        for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
            for at, audio in zip(group, run(group), strict=True):
                outputs[at] = audio
    return outputs


def _generate(model, requests, chunks):
    """The takes of one batch, chunk of text by chunk, as NeMo's inference runner decodes
    them. The model draws the codes of all rows from the one global generator: here each
    row draws from the stream of its own seed."""
    from unittest.mock import patch

    import torch
    from nemo.collections.tts.parts.utils.tts_dataset_utils import stack_tensors

    streams = [torch.Generator(model.device).manual_seed(request.seed) for request in requests]
    multinomial = torch.multinomial

    def draw(probabilities, count):
        # With guidance the rows are the takes, then their unconditional copies.
        drawn = probabilities.new_empty((len(probabilities), count), dtype=torch.long)
        for row, stream in enumerate(streams):
            drawn[row :: len(streams)] = multinomial(
                probabilities[row :: len(streams)], count, generator=stream
            )
        return drawn

    steps = len(chunks[0][0])
    model.decoder.reset_cache(use_cache=model.use_kv_cache_for_inference and steps == 1)
    state = model.create_chunk_state(batch_size=len(requests))
    codes = [[] for _ in requests]
    with patch.object(torch, "multinomial", draw):
        for step in range(steps):
            lengths = [sizes[step] for _, sizes, _ in chunks]
            batch = {
                "text": stack_tensors([tokens[step] for tokens, _, _ in chunks], max_lens=[max(lengths)]).to(
                    model.device
                ),
                "text_lens": torch.tensor(lengths, device=model.device, dtype=torch.long),
                "speaker_indices": [speaker for _, _, speaker in chunks],
            }
            output = model.generate_speech(
                batch,
                chunk_state=state,
                end_of_text=[step == steps - 1] * len(requests),
                beginning_of_text=step == 0,
                use_cfg=True,
                use_local_transformer_for_inference=True,
            )
            for row, length in enumerate(output.predicted_codes_lens.tolist()):
                if length:
                    codes[row].append(output.predicted_codes[row, :, :length])
    takes = []
    for row in codes:
        samples = []
        if row:
            # `generate_speech` joins the chunks of a long text: one that stopped at `max_decoder_steps` cannot be observed.
            row = torch.cat(row, dim=1).unsqueeze(0)
            length = torch.tensor([row.shape[2]], device=model.device, dtype=torch.long)
            audio, samples_count = model._codec_helper.codes_to_audio(row, length)[:2]
            samples = audio[0, : int(samples_count[0])].float().cpu().numpy()
        takes.append(take("Magpie-TTS", samples, model.output_sample_rate))
    return takes


def synthesize_magpie(spec, request):
    (audio,) = batch_magpie(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_magpie.batch = batch_magpie
