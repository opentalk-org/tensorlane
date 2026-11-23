"""LFM3-Audio 2B: Liquid AI's 2.0B speech and text model, used here for speech synthesis
only. 18 languages (Polish and English included), LFM Open License v1.0. It does not clone
voices: `voice.parameters["voice"]` is `female` or `male`, and each take samples its speaker.
It generates up to 16 takes at a time.

Status: run on CUDA (bfloat16), English and Polish: 136 takes in batches of 16 in 111 s
(0.77 s per take after a first call of 19 s), none failed, 4.9 GB of GPU memory; word error
rate 10.8% in English (the recognizer adds words to takes of one or two words) and 7.3% in
Polish.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "LiquidAI/LFM3-Audio-2B"
MODEL_REVISION = "2d6c1f99c129b3ef07a8d168bc0ff08e2bdb93f1"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 24000
LANGUAGES = {"en": "American English", "pl": "Polish"}
# Takes generated together.
ROWS = 16


@cache
def load_lfm3_audio(model_id, revision, checkpoint):
    """The model, its processor and its codec, from the revision's own modeling code."""
    import torch
    from transformers import AutoModelForMultimodalLM, AutoProcessor

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = AutoModelForMultimodalLM.from_pretrained(
        model_id,
        revision=revision,
        dtype=torch.bfloat16 if device == "cuda" else torch.float32,
        device_map=device,
        trust_remote_code=True,
    ).eval()
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    processor = AutoProcessor.from_pretrained(model_id, revision=revision, trust_remote_code=True)
    return model, processor, processor.audio_tokenizer.to(device=device).eval()


def batch_lfm3_audio(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` decodes a
    left-padded batch of `ROWS` prompts; each take samples its speech frames from its own seed."""
    import torch

    model, processor, codec = load_lfm3_audio(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        # 80 ms a frame: the model card's 256 ends a take at 20 s, short of the 500-character texts.
        max_new_tokens=1024,
        audio_temperature=1.0,
        audio_top_k=128,
        audio_repetition_penalty=1.1,
        audio_repetition_window=4096,
    )
    settings.update(spec.get("inference", {}))
    requests = list(requests)

    def run(group):
        try:
            with torch.no_grad():
                return _generate(model, processor, codec, [requests[at] for at in group], settings)
        except Exception as error:
            if "cuda" in str(error).lower():
                # The device failed, not the take: every later call in this process fails too.
                raise
            # A batch fails as a whole: its takes run again one by one, and each keeps its own failure.
            return [error] if len(group) == 1 else [audio for at in group for audio in run([at])]

    outputs = [None] * len(requests)
    # Texts of similar length decode together: a group runs until its longest take ends.
    rows = sorted(range(len(requests)), key=lambda at: len(requests[at].text))
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        for at, audio in zip(group, run(group), strict=True):
            outputs[at] = audio
    return outputs


def _generate(model, processor, codec, requests, settings):
    """The takes of one call of `generate`. Upstream draws the frames of all rows from the
    one global generator: here each row draws from the stream of its own seed."""
    import torch
    from transformers import RepetitionPenaltyLogitsProcessor

    conversations = [
        [
            {
                "role": "system",
                "content": f"Perform TTS in {LANGUAGES.get(request.language, request.language)}"
                f" using a {request.voice.parameters.get('voice', 'female')} voice.",
            },
            {"role": "user", "content": request.text},
            {"role": "assistant", "content": "<|audio_start|>"},
        ]
        for request in requests
    ]
    inputs = processor.apply_chat_template(
        conversations,
        continue_final_message=True,
        tokenize=True,
        return_dict=True,
        return_tensors="pt",
        processor_kwargs=dict(padding=True, padding_side="left"),
    ).to(model.device)
    config = model.config
    streams = [torch.Generator(model.device).manual_seed(request.seed) for request in requests]
    # The rows `generate` asks frames for: every row, until its end-of-audio frame.
    speaking = list(range(len(requests)))

    def sample(hidden, temperature=None, top_k=None, repetition_penalty=None, history=None, warpers=None):
        # `sample_audio_frame`: the codebooks of a frame are revealed in a random order over the passes of
        # the schedule, each pass sampling its codebooks from the depth decoder's scores.
        single = hidden.ndim == 1
        if single:
            hidden, history = hidden[None], [history]
        past = None if history[0] is None else torch.stack(tuple(history))
        codes = hidden.new_zeros((len(speaking), config.num_codebooks), dtype=torch.long)
        revealed = torch.zeros_like(codes, dtype=torch.bool)
        order = torch.stack(
            [
                torch.randperm(config.num_codebooks, generator=streams[row], device=hidden.device)
                for row in speaking
            ]
        )
        for pick in order.split(config.maskgit_schedule, dim=1):
            logits = model.model.depth_decoder(hidden, codes, ~revealed).float()
            scores = logits.gather(1, pick[:, :, None].expand(-1, -1, logits.shape[-1])).flatten(0, 1)
            if past is not None and repetition_penalty not in (None, 1.0):
                seen = past.gather(2, pick[:, None, :].expand(-1, past.shape[1], -1)).transpose(1, 2)
                scores = RepetitionPenaltyLogitsProcessor(float(repetition_penalty))(
                    seen.flatten(0, 1).to(scores.device), scores
                )
            if warpers:
                for warper in warpers:
                    scores = warper(None, scores)
                chances = scores.softmax(-1).unflatten(0, pick.shape)
                drawn = torch.stack(
                    [
                        torch.multinomial(chances[at], 1, generator=streams[row])[:, 0]
                        for at, row in enumerate(speaking)
                    ]
                )
            else:
                drawn = scores.argmax(-1).unflatten(0, pick.shape)
            codes.scatter_(1, pick, drawn)
            revealed.scatter_(1, pick, True)
        ended = (codes == config.audio_eos_code).any(1).tolist()
        speaking[:] = [row for row, end in zip(speaking, ended, strict=True) if not end]
        return codes[0] if single else codes

    model.sample_audio_frame = sample
    try:
        output = model.generate(**inputs, return_dict_in_generate=True, **settings)
    finally:
        del model.sample_audio_frame
    takes = []
    for row, frames in enumerate(output.audio_lengths.tolist()):
        # Every generated slot is a speech frame until the end-of-audio frame, which is not returned.
        capped = frames >= settings["max_new_tokens"]
        samples = []
        if frames and not capped:
            codes = output.audio_codes[row : row + 1, :, :frames]
            samples = codec.decode(codes).audio_values[0].float().cpu().numpy()
        takes.append(take("LFM3-Audio", samples, SAMPLE_RATE, capped=capped))
    return takes


def synthesize_lfm3_audio(spec, request):
    (audio,) = batch_lfm3_audio(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_lfm3_audio.batch = batch_lfm3_audio
