"""VibeVoice 1.5B: Microsoft's next-token diffusion model on a Qwen2.5 1.5B language model,
English and Chinese, no Polish, MIT. It clones the voice of a reference recording (no
transcript used).

Status: run on CUDA in padded batches of 8: 3.1 s per take with the GPU to itself, 8.5 GB of GPU
memory, 7% word error rate on 24 English takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "microsoft/VibeVoice-1.5B"
MODEL_REVISION = "c00898d257e6b46004e3e2866a47534085fb685a"
# The processor takes its tokenizer from the repository `preprocessor_config.json` names.
TOKENIZER_REVISION = "8faed761d45a263340a0528343f099c05c9a4323"
SAMPLE_RATE = 24000
# Takes decoded together.
ROWS = 8


@cache
def load_vibevoice_15b(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from vibevoice.modular.modeling_vibevoice_inference import VibeVoiceForConditionalGenerationInference
    from vibevoice.processor.vibevoice_processor import VibeVoiceProcessor

    cuda = torch.cuda.is_available()
    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.json", "*.safetensors"])
    processor = VibeVoiceProcessor.from_pretrained(path, revision=TOKENIZER_REVISION)
    model = VibeVoiceForConditionalGenerationInference.from_pretrained(
        path,
        torch_dtype=torch.bfloat16 if cuda else torch.float32,
        device_map="cuda" if cuda else "cpu",
        attn_implementation="sdpa",
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return processor, model.eval()


def batch_vibevoice_15b(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` decodes a
    padded batch of `ROWS` takes; each take draws its diffusion noise from its own seed."""
    processor, model = load_vibevoice_15b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(cfg_scale=1.3, ddpm_steps=10)
    settings.update(spec.get("inference", {}))
    model.set_ddpm_inference_steps(num_steps=settings["ddpm_steps"])
    requests = list(requests)

    def run(group):
        try:
            return _generate(processor, model, [requests[at] for at in group], settings["cfg_scale"])
        except Exception as error:
            if "cuda" in str(error).lower():
                # The device failed, not the take: every later call in this process fails too.
                raise
            # A batch fails as a whole: its takes run again one by one, and each keeps its own failure.
            return [error] if len(group) == 1 else [audio for at in group for audio in run([at])]

    outputs = [None] * len(requests)
    # Texts of similar length decode together: a group runs until its longest take ends. A
    # group's takes all have a reference or none.
    cloned = [at for at, request in enumerate(requests) if request.voice.reference_audio is not None]
    for rows in (cloned, [at for at in range(len(requests)) if at not in set(cloned)]):
        rows.sort(key=lambda at: len(requests[at].text))
        for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
            for at, audio in zip(group, run(group), strict=True):
                outputs[at] = audio
    return outputs


@cache
def _reference(path, rate):
    """The recording as the processor reads a path. The processor picks a reader by the
    file's suffix, and a checkpoint row's reference is a file without one."""
    import librosa

    return librosa.load(path, sr=rate, mono=True)[0]


def _generate(processor, model, requests, cfg_scale):
    """The takes of one call of `generate`. Upstream draws the noise of all rows from one
    stream: here each row draws from the stream of its own seed."""
    import torch

    cloned = requests[0].voice.reference_audio is not None
    rate = processor.audio_processor.sampling_rate
    inputs = processor(
        text=["Speaker 1: " + request.text.replace("\n", " ") for request in requests],
        voice_samples=[[_reference(str(request.voice.reference_audio), rate)] for request in requests]
        if cloned
        else None,
        padding=True,
        return_tensors="pt",
        return_attention_mask=True,
    )
    inputs = {
        key: value.to(model.device) if torch.is_tensor(value) else value for key, value in inputs.items()
    }
    # Upstream draws on the CPU.
    streams = [torch.Generator().manual_seed(request.seed) for request in requests]
    drawing = list(range(len(requests)))

    def note(embedding, tokens):
        # `generate` embeds every row's next token just before it samples the rows that go on with speech.
        if tokens[0].dim() == 1:
            drawing[:] = (tokens[0] == processor.tokenizer.speech_diffusion_id).nonzero().flatten().tolist()

    def sample(condition, neg_condition, cfg_scale=3.0):
        # `sample_speech_tokens`, with the noise of each row from its own stream.
        scheduler, head = model.model.noise_scheduler, model.model.prediction_head
        scheduler.set_timesteps(model.ddpm_inference_steps)
        condition = torch.cat([condition, neg_condition], dim=0).to(head.device)
        noise = torch.stack(
            [torch.randn(model.config.acoustic_vae_dim, generator=streams[row]) for row in drawing]
        )
        speech = torch.cat([noise, noise], dim=0).to(condition)
        for step in scheduler.timesteps:
            half = speech[: len(speech) // 2]
            combined = torch.cat([half, half], dim=0)
            eps = head(combined, step.repeat(combined.shape[0]).to(combined), condition=condition)
            cond_eps, uncond_eps = torch.split(eps, len(eps) // 2, dim=0)
            half_eps = uncond_eps + cfg_scale * (cond_eps - uncond_eps)
            speech = scheduler.step(torch.cat([half_eps, half_eps], dim=0), step, speech).prev_sample
        return speech[: len(speech) // 2]

    hook = model.get_input_embeddings().register_forward_pre_hook(note)
    model.sample_speech_tokens = sample
    try:
        outputs = model.generate(
            **inputs,
            max_new_tokens=None,
            cfg_scale=cfg_scale,
            tokenizer=processor.tokenizer,
            generation_config={"do_sample": False},
            show_progress_bar=False,
        )
    finally:
        del model.sample_speech_tokens
        hook.remove()
    return [
        take(
            "VibeVoice 1.5B",
            [] if audio is None else audio.float().cpu().numpy(),
            SAMPLE_RATE,
            capped=bool(capped),
        )
        for audio, capped in zip(outputs.speech_outputs, outputs.reach_max_step_sample, strict=True)
    ]


def synthesize_vibevoice_15b(spec, request):
    (audio,) = batch_vibevoice_15b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_vibevoice_15b.batch = batch_vibevoice_15b
