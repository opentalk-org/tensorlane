"""Chatterbox: Resemble AI's 1.2B token-to-speech model with its 23-language T3 (Polish and
English included), MIT, clones the voice of a reference recording (no transcript used).

Status: run on CUDA: 2.6 s per take in batches of 16 beside another job, 9 GB of GPU memory,
word error rate 3.7% in English and 7.9% in Polish on 24 takes. `generate` takes one text; the
adapter runs T3's decoding loop over upstream's modules for several takes at once.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import seed_torch, take

MODEL_ID = "ResembleAI/chatterbox"
MODEL_REVISION = "5bb1f6ee58e50c3b8d408bc82a6d3740c2db6e18"
WEIGHTS = "t3_mtl23ls_v2.safetensors"
FILES = ["ve.pt", WEIGHTS, "s3gen.pt", "grapheme_mtl_merged_expanded_v1.json", "conds.pt", "Cangjie5_TC.json"]
# `generate` stops T3 at 1000 speech tokens of 40 ms without saying so.
TOKEN_CAP = 1000
# Takes T3 decodes together, each as a pair of rows for guidance: the cache of 16 takes at the
# cap needs more than the 16 GB the model may use beside scoring.
ROWS = 8


@cache
def load_chatterbox(model_id, revision, checkpoint):
    import torch
    from chatterbox.mtl_tts import ChatterboxMultilingualTTS
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = ChatterboxMultilingualTTS.from_local(path, device, t3_model=WEIGHTS)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.t3.load_state_dict(load_file(checkpoint))
    return model, model.conds


@cache
def conditionals(model, reference, exaggeration):
    """What the model keeps of one reference recording: `generate` encodes it again at every call."""
    model.prepare_conditionals(reference, exaggeration=exaggeration)
    return model.conds


def batch_chatterbox(spec, requests):
    """One audio per request, or the exception that take failed with. T3 decodes the speech
    tokens of `ROWS` takes together, each take sampling from its own seed; the decoder then
    turns each take's tokens into audio."""
    model, built_in = load_chatterbox(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        exaggeration=0.5, cfg_weight=0.5, temperature=0.8, repetition_penalty=1.2, min_p=0.05, top_p=1.0
    )
    settings.update(spec.get("inference", {}))
    exaggeration = settings.pop("exaggeration")
    requests = list(requests)
    outputs, prompts = [None] * len(requests), {}
    for at, request in enumerate(requests):
        reference = request.voice.reference_audio
        try:
            if reference is not None:
                voice = conditionals(model, str(reference), exaggeration)
            elif built_in is None:
                raise ValueError("Chatterbox has no built-in voice: the take needs a reference recording")
            else:
                voice = _with_exaggeration(model, built_in, exaggeration)
            prompts[at] = voice, _prompt(model, voice, request.text, request.language, settings["cfg_weight"])
        except Exception as error:
            outputs[at] = _failure(error)
    # Texts of similar length decode together: a group stops when its longest take does.
    rows = sorted(prompts, key=lambda at: len(requests[at].text))
    tokens = []
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        tokens += _speech_tokens(
            model, [prompts[at][1] for at in group], [requests[at].seed for at in group], **settings
        )
    for at, speech in zip(rows, tokens, strict=True):
        try:
            if speech is None:
                outputs[at] = take("Chatterbox", (), model.sr, capped=True)
            else:
                outputs[at] = take(
                    "Chatterbox", _audio(model, prompts[at][0], speech, requests[at].seed), model.sr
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


def _with_exaggeration(model, voice, exaggeration):
    """The built-in voice at this exaggeration, as `generate` sets it."""
    if float(voice.t3.emotion_adv[0, 0, 0]) == float(exaggeration):
        return voice
    import torch
    from chatterbox.models.t3.modules.cond_enc import T3Cond

    t3 = T3Cond(
        speaker_emb=voice.t3.speaker_emb,
        cond_prompt_speech_tokens=voice.t3.cond_prompt_speech_tokens,
        emotion_adv=exaggeration * torch.ones(1, 1, 1),
    ).to(device=model.device)
    return type(voice)(t3, voice.gen)


def _prompt(model, voice, text, language, cfg_weight):
    """What T3 reads before a take's first speech token, as `generate` and `T3.inference`
    build it: one row with the text and one without, for guidance."""
    import torch
    from chatterbox.mtl_tts import SUPPORTED_LANGUAGES, punc_norm

    if language.lower() not in SUPPORTED_LANGUAGES:
        raise ValueError(f"Unsupported language_id '{language}'")
    t3 = model.t3
    with torch.inference_mode():
        text_tokens = model.tokenizer.text_to_tokens(punc_norm(text), language_id=language.lower())
        text_tokens = torch.cat([text_tokens, text_tokens], dim=0).to(model.device, torch.long)
        text_tokens = torch.nn.functional.pad(text_tokens, (1, 0), value=t3.hp.start_text_token)
        text_tokens = torch.nn.functional.pad(text_tokens, (0, 1), value=t3.hp.stop_text_token)
        start = t3.hp.start_speech_token * torch.ones_like(text_tokens[:, :1])
        embeds, _ = t3.prepare_input_embeds(
            t3_cond=voice.t3, text_tokens=text_tokens, speech_tokens=start, cfg_weight=cfg_weight
        )
        first = t3.speech_emb(start[:1]) + t3.speech_pos_emb.get_fixed_embedding(0)
        return torch.cat([embeds, first.expand(2, -1, -1)], dim=1)


def _speech_tokens(model, prompts, seeds, temperature, cfg_weight, repetition_penalty, min_p, top_p):
    """`T3.inference` for several takes at once: per take its speech tokens with the stop
    token, or None when it reached `TOKEN_CAP` without it. The prompts are padded on the left;
    each take draws its tokens with the uniform numbers of its own seed, whatever batch it is in."""
    import torch
    from transformers.generation.logits_process import (
        MinPLogitsWarper,
        RepetitionPenaltyLogitsProcessor,
        TopPLogitsWarper,
    )

    t3, device = model.t3, model.device
    penalty = RepetitionPenaltyLogitsProcessor(penalty=float(repetition_penalty))
    least, nucleus = MinPLogitsWarper(min_p=min_p), TopPLogitsWarper(top_p=top_p)
    with torch.inference_mode():
        width = max(prompt.shape[1] for prompt in prompts)
        # Rows 2n and 2n + 1 are take n with and without its text.
        embeds = torch.cat(
            [torch.nn.functional.pad(prompt, (0, 0, width - prompt.shape[1], 0)) for prompt in prompts]
        )
        padding = torch.tensor(
            [width - prompt.shape[1] for prompt in prompts for _ in range(2)], device=device
        )
        mask = (torch.arange(width, device=device)[None] >= padding[:, None]).long()
        uniform = torch.stack(
            [
                torch.rand(TOKEN_CAP, generator=torch.Generator(device).manual_seed(seed), device=device)
                for seed in seeds
            ]
        ).double()
        output = t3.tfmr(inputs_embeds=embeds, attention_mask=mask, use_cache=True)
        history = torch.full((len(prompts), 1), t3.hp.start_speech_token, device=device)
        ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        for step in range(TOKEN_CAP):
            logits = t3.speech_head(output[0][:, -1])
            logits = logits[0::2] + cfg_weight * (logits[0::2] - logits[1::2])
            logits = penalty(history, logits)
            if temperature != 1.0:
                logits = logits / temperature
            logits = nucleus(history, least(history, logits))
            # Float64 keeps the scaled uniform number below the total, so a token of probability 0 is never drawn.
            cumulative = torch.softmax(logits, dim=-1).double().cumsum(-1)
            token = torch.searchsorted(
                cumulative, uniform[:, step : step + 1] * cumulative[:, -1:], right=True
            )
            token = token.clamp(max=logits.shape[-1] - 1)
            history = torch.cat([history, token], dim=1)
            ended |= token[:, 0] == t3.hp.stop_speech_token
            if step == TOKEN_CAP - 1 or bool(ended.all()):
                break
            embed = t3.speech_emb(token) + t3.speech_pos_emb.get_fixed_embedding(step + 1)
            mask = torch.cat([mask, torch.ones_like(mask[:, :1])], dim=1)
            output = t3.tfmr(
                inputs_embeds=embed.repeat_interleave(2, dim=0),
                past_key_values=output.past_key_values,
                attention_mask=mask,
                use_cache=True,
            )
        tokens = []
        for row in history[:, 1:].cpu():
            stops = (row == t3.hp.stop_speech_token).nonzero()
            tokens.append(row[: int(stops[0]) + 1] if len(stops) else None)
        return tokens


def _audio(model, voice, speech, seed):
    """The audio of one take's speech tokens, as `generate` makes it: the decoder's steps from
    the take's seed, without the last token's 40 ms, then the watermark."""
    import torch
    from chatterbox.models.s3gen import S3GEN_SR
    from chatterbox.models.s3tokenizer import S3_TOKEN_RATE, drop_invalid_tokens

    seed_torch(seed)
    with torch.inference_mode():
        speech = drop_invalid_tokens(speech).to(model.device)
        wav, _ = model.s3gen.inference(speech_tokens=speech, ref_dict=voice.gen)
        wav = wav.squeeze(0).detach().cpu().numpy()
        wav = wav[: max(1, len(speech) - 1) * (S3GEN_SR // S3_TOKEN_RATE)]
        return model.watermarker.apply_watermark(wav, sample_rate=model.sr)


def synthesize_chatterbox(spec, request):
    (audio,) = batch_chatterbox(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_chatterbox.batch = batch_chatterbox
