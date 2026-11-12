"""Audio8 TTS Realistic 0.6B: a 601M dual-autoregressive model with its own 44.1 kHz codec,
a fine-tune of Audio8 TTS Preview 0.6B with the same code. On CUDA it runs in that model's
loop (`audio8_fast.py`, 16 takes a frame as one CUDA graph), elsewhere from its published
Transformers code. 23 languages (Polish and English included), Apache 2.0, clones the voice
of a reference recording and its transcript.

Status: run against the weights on CUDA. The loop of `audio8_fast.py` makes 24 takes in
batches of 16 in 32 s, 21 s of it the first call with the load, beside another job on the
same GPU, at 0.5% word error rate on 9 English takes and 11% on 15 Polish ones (1.2% and 10%
on the same takes one at a time); the 374 takes were not run. A one-word text is sometimes
followed by "said". The Transformers code on padded batches of 16 takes 86 ms a frame
whatever the batch: 2.3 s per take, in 12 GB. It was not run on a CPU.
"""

from functools import cache

from examples.speech.models.audio8_fast import batch_audio8_fast
from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "Edge0/Audio8-TTS-Realistic-0.6b"
MODEL_REVISION = "23c305cc013fde378edb459f538317043c993a74"
WEIGHTS = "model.safetensors"


def batch_audio8_realistic(spec, requests):
    """One audio per request, or the exception that take failed with, at the sampling
    settings of this model's card: the takes of `batch_audio8_fast` on CUDA, and of
    `batch_audio8_transformers` elsewhere."""
    import torch

    settings = dict(temperature=0.8, top_p=0.95, top_k=50)
    settings.update(spec.get("inference", {}))
    batch = batch_audio8_fast if torch.cuda.is_available() else batch_audio8_transformers
    return batch({**spec, "inference": settings}, requests)


@cache
def load_audio8_realistic(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoModel, AutoProcessor

    device = "cuda" if torch.cuda.is_available() else "cpu"
    dtype = torch.bfloat16 if device == "cuda" else torch.float32
    path = snapshot_download(model_id, revision=revision)
    processor = AutoProcessor.from_pretrained(path, trust_remote_code=True)
    model = AutoModel.from_pretrained(path, trust_remote_code=True, dtype=dtype).eval().to(device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return processor, model


def batch_audio8_transformers(spec, requests):
    """One audio per request, or the exception that take failed with. Takes with a reference
    and takes without one run as two padded batches; a batch that fails runs its takes one
    by one. Each take samples from its own seed's stream; half-precision arithmetic over a
    padded batch still makes its exact audio vary with the batch it ran in."""
    processor, model = load_audio8_realistic(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, temperature=0.8, top_p=0.95, top_k=50)
    settings.update(spec.get("inference", {}))
    outputs = [None] * len(requests)
    groups = {}
    for i, request in enumerate(requests):
        groups.setdefault(request.voice.reference_audio is not None, []).append(i)
    for referenced, indices in groups.items():
        prompt = dict(text=[requests[i].text for i in indices])
        if referenced:
            prompt["reference_audio"] = [str(requests[i].voice.reference_audio) for i in indices]
            prompt["reference_text"] = [requests[i].voice.reference_text for i in indices]
        model._sample = _sampler([requests[i].seed for i in indices], model.device)
        try:
            inputs = {name: value.to(model.device) for name, value in processor(**prompt).items()}
            generated = model.generate(**inputs, do_sample=True, return_dict_in_generate=True, **settings)
            waveforms, lengths = model.decode_audio(generated.codes)
        except Exception as error:
            failure = error
        else:
            failure = None
        finally:
            del model._sample
        for row, i in enumerate(indices):
            if failure is None:
                samples = waveforms[row, : int(lengths[row])].float().cpu().numpy()
                capped = not bool(generated.finished[row])
                outputs[i] = take("Audio8", samples, model.config.codec_sample_rate, capped=capped)
            elif len(indices) == 1:
                outputs[i] = failure
            else:
                (outputs[i],) = batch_audio8_transformers(spec, [requests[i]])
    return outputs


def _sampler(seeds, device):
    """The model's categorical sampler with one random stream per row, not one per batch."""
    import torch

    streams = [torch.Generator(device).manual_seed(seed) for seed in seeds]

    def sample(scores, generator=None):
        probabilities = torch.softmax(scores, dim=-1)
        random = torch.stack(
            [
                torch.rand(row.shape, dtype=row.dtype, device=row.device, generator=stream)
                for row, stream in zip(probabilities, streams, strict=True)
            ]
        )
        return torch.argmax(probabilities / -torch.log(random), dim=-1)

    return sample


def synthesize_audio8_realistic(spec, request):
    (audio,) = batch_audio8_realistic(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_audio8_realistic.batch = batch_audio8_realistic
