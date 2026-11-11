"""Chatterbox Turbo: Resemble AI's 744M token-to-speech model on a GPT-2 T3 with a two-step
decoder, English only (no Polish), MIT, clones the voice of a reference recording (no
transcript used).

Status: run on CUDA: the 136 English takes in 116 s in batches of 16, 11 GB of GPU memory,
3.8% word error rate. `generate` takes one text; the adapter runs T3's decoding loop over
upstream's modules for several takes at once.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import seed_torch, take

MODEL_ID = "ResembleAI/chatterbox-turbo"
MODEL_REVISION = "749d1c1a46eb10492095d68fbcf55691ccf137cd"
WEIGHTS = "t3_turbo_v1.safetensors"
FILES = [
    "ve.safetensors",
    WEIGHTS,
    "s3gen_meanflow.safetensors",
    "conds.pt",
    "vocab.json",
    "merges.txt",
    "added_tokens.json",
    "special_tokens_map.json",
    "tokenizer_config.json",
]
# `generate` stops T3 after its first speech token and 1000 more (40 ms each) without saying so.
TOKEN_CAP = 1001
# Takes T3 decodes together: its cache of 16 takes at the cap needs more than the 16 GB the model may use beside scoring.
ROWS = 8
# S3Gen's vocabulary: T3's start and stop tokens lie above it.
SPEECH_TOKENS = 6561


@cache
def load_chatterbox_turbo(model_id, revision, checkpoint):
    import torch
    from chatterbox.tts_turbo import ChatterboxTurboTTS
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = ChatterboxTurboTTS.from_local(path, device)
    loudness = model.norm_loudness
    # numpy 2 multiplies the float32 reference by the float64 gain into float64, which the tokenizer's mel filters refuse.
    model.norm_loudness = lambda wav, *rest, **options: loudness(wav, *rest, **options).astype(wav.dtype)
    if checkpoint is not None:
        from safetensors.torch import load_file

        # `from_local` deletes the unused `tfmr.wte` that the weights file still holds.
        state = load_file(checkpoint)
        model.t3.load_state_dict({key: state[key] for key in state if not key.startswith("tfmr.wte.")})
    return model, model.conds


@cache
def conditionals(model, reference):
    """What the model keeps of one reference recording: `generate` encodes it again at every call."""
    model.prepare_conditionals(reference)
    return model.conds


def batch_chatterbox_turbo(spec, requests):
    """One audio per request, or the exception that take failed with. T3 decodes the speech
    tokens of `ROWS` takes together, each take sampling from its own seed; the decoder then
    turns each take's tokens into audio."""
    model, built_in = load_chatterbox_turbo(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=0.95, top_k=1000, repetition_penalty=1.2)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs, voices = [None] * len(requests), {}
    for at, request in enumerate(requests):
        reference = request.voice.reference_audio
        try:
            voices[at] = built_in if reference is None else conditionals(model, str(reference))
        except Exception as error:
            outputs[at] = _failure(error)
    # Texts of similar length decode together: a group stops when its longest take does.
    rows = sorted(voices, key=lambda at: len(requests[at].text))
    tokens = []
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        tokens += _speech_tokens(
            model,
            [voices[at] for at in group],
            [requests[at].text for at in group],
            [requests[at].seed for at in group],
            **settings,
        )
    for at, speech in zip(rows, tokens, strict=True):
        try:
            if speech is None:
                outputs[at] = take("Chatterbox Turbo", (), model.sr, capped=True)
            else:
                outputs[at] = take(
                    "Chatterbox Turbo", _audio(model, voices[at], speech, requests[at].seed), model.sr
                )
        except Exception as error:
            outputs[at] = _failure(error)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _speech_tokens(model, voices, texts, seeds, temperature, top_k, top_p, repetition_penalty):
    """T3's `inference_turbo` for several takes at once: per take its speech tokens, or None
    when it reached `TOKEN_CAP` without its stop token. The prompts are padded on the left; each
    take draws its tokens with the uniform numbers of its own seed, whatever batch it is in."""
    import torch
    from chatterbox.tts_turbo import punc_norm
    from transformers.generation.logits_process import (
        LogitsProcessorList,
        RepetitionPenaltyLogitsProcessor,
        TemperatureLogitsWarper,
        TopKLogitsWarper,
        TopPLogitsWarper,
    )

    t3, device = model.t3, model.device
    # The processors and their order are `inference_turbo`'s.
    processors = LogitsProcessorList()
    if temperature > 0 and temperature != 1.0:
        processors.append(TemperatureLogitsWarper(temperature))
    if top_k > 0:
        processors.append(TopKLogitsWarper(top_k))
    if top_p < 1.0:
        processors.append(TopPLogitsWarper(top_p))
    if repetition_penalty != 1.0:
        processors.append(RepetitionPenaltyLogitsProcessor(repetition_penalty))
    with torch.inference_mode():
        prompts = []
        for voice, text in zip(voices, texts, strict=True):
            text_tokens = model.tokenizer(punc_norm(text), return_tensors="pt", padding=True, truncation=True)
            text_tokens = text_tokens.input_ids.to(device)
            start = t3.hp.start_speech_token * torch.ones_like(text_tokens[:, :1])
            embeds, _ = t3.prepare_input_embeds(
                t3_cond=voice.t3, text_tokens=text_tokens, speech_tokens=start, cfg_weight=0.0
            )
            prompts.append(embeds[0])
        lengths = torch.tensor([len(prompt) for prompt in prompts], device=device)
        width = int(lengths.max())
        embeds = torch.stack(
            [torch.nn.functional.pad(prompt, (0, 0, width - len(prompt), 0)) for prompt in prompts]
        )
        padding = (width - lengths)[:, None]
        columns = torch.arange(width, device=device)[None]
        mask = (columns >= padding).long()
        uniform = torch.stack(
            [
                torch.rand(TOKEN_CAP, generator=torch.Generator(device).manual_seed(seed), device=device)
                for seed in seeds
            ]
        ).double()
        output = t3.tfmr(
            inputs_embeds=embeds,
            attention_mask=mask,
            position_ids=(columns - padding).clamp(min=0),
            use_cache=True,
        )
        history = torch.full((len(prompts), 1), t3.hp.start_speech_token, device=device)
        ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        sampled = []
        for step in range(TOKEN_CAP):
            logits = t3.speech_head(output[0][:, -1])
            # Float64 keeps the scaled uniform number below the total, so a token of probability 0 is never drawn.
            cumulative = torch.softmax(processors(history, logits), dim=-1).double().cumsum(-1)
            token = torch.searchsorted(
                cumulative, uniform[:, step : step + 1] * cumulative[:, -1:], right=True
            )
            token = token.clamp(max=logits.shape[-1] - 1)
            sampled.append(token)
            ended |= token[:, 0] == t3.hp.stop_speech_token
            if step == TOKEN_CAP - 1 or bool(ended.all()):
                break
            history = torch.cat(sampled, dim=1)
            mask = torch.cat([mask, torch.ones_like(mask[:, :1])], dim=1)
            output = t3.tfmr(
                inputs_embeds=t3.speech_emb(token),
                past_key_values=output.past_key_values,
                attention_mask=mask,
                position_ids=(lengths + step)[:, None],
                use_cache=True,
            )
        tokens = []
        for row in torch.cat(sampled, dim=1).cpu():
            stops = (row == t3.hp.stop_speech_token).nonzero()
            tokens.append(row[: int(stops[0])] if len(stops) else None)
        return tokens


def _audio(model, voice, speech, seed):
    """The audio of one take's speech tokens, as `generate` makes it: the decoder's two steps
    from the take's seed, then the watermark."""
    import torch
    from chatterbox.models.s3gen.const import S3GEN_SIL

    seed_torch(seed)
    speech = torch.cat([speech[speech < SPEECH_TOKENS], torch.tensor([S3GEN_SIL] * 3)]).to(model.device)
    wav, _ = model.s3gen.inference(speech_tokens=speech, ref_dict=voice.gen, n_cfm_timesteps=2)
    return model.watermarker.apply_watermark(wav.squeeze(0).detach().cpu().numpy(), sample_rate=model.sr)


def synthesize_chatterbox_turbo(spec, request):
    (audio,) = batch_chatterbox_turbo(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_chatterbox_turbo.batch = batch_chatterbox_turbo
