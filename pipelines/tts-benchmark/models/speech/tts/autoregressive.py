"""Variable-length prompt and codec batches shared by speech generators."""

from ...audio.wav import decode_wav_bytes


def validate_references(audio, transcripts):
    """For continuation models, never turn an incomplete clone into unrelated speech."""
    for row, (clip, text) in enumerate(zip(audio, transcripts, strict=True)):
        if clip is None and not text:
            continue
        if not clip or not (text and text.strip()):
            raise ValueError(f"Expected both reference_audio and reference_text at row {row}")


def causal_mask(starts, width: int):
    """Causal mask for left padding. Padded queries can attend only to themselves."""
    import torch

    pos = torch.arange(width, device=starts.device)
    causal = pos[None, :] <= pos[:, None]
    valid = pos[None, :] >= starts[:, None]
    return (causal & valid[:, None, :] | torch.eye(width, device=starts.device, dtype=torch.bool))[:, None]


def prefill(model, prompts, embed, project, keys, values, end: int):
    """Fill the variable-length KV prefix and return the final valid hidden state of every row."""
    import torch
    import torch.nn.functional as F

    device = keys[0].device
    sizes = [p.shape[1] for p in prompts]
    width = max(sizes)
    if min(sizes) < 1 or width > end:
        raise ValueError("Invalid prompt length")
    starts = width - torch.tensor(sizes, device=device)
    # One embedding pass over all valid tokens, including the codebook lookup.
    x = embed(torch.cat([p.T for p in prompts]).to(device))
    x = torch.nn.utils.rnn.pad_sequence(x.split(sizes), batch_first=True, padding_side="left")
    mask = causal_mask(starts, width)
    positions = (torch.arange(width, device=device) - starts[:, None]).clamp_min(0)
    turn = model.freqs_cis[positions]
    for layer, key_cache, value_cache in zip(model.layers, keys, values, strict=True):
        attention = layer.attention
        query, key, value = project(attention, layer.attention_norm(x), turn)
        group = attention.n_head // attention.n_local_heads
        attended = F.scaled_dot_product_attention(
            query,
            key.repeat_interleave(group, dim=1),
            value.repeat_interleave(group, dim=1),
            attn_mask=mask,
        )
        x = x + attention.wo(attended.transpose(1, 2).reshape(len(prompts), width, -1))
        x = x + layer.feed_forward(layer.ffn_norm(x))
        key_cache[:, :, end - width : end] = key
        value_cache[:, :, end - width : end] = value
    return x[:, -1]


def reference_codes(cache, references, encode, rate, device, dtype=None):
    """Pass all distinct misses to a length-aware codec once. Do not retain padded storage."""
    import torch

    def compute(missing):
        waves = [torch.as_tensor(decode_wav_bytes(data, rate=rate)[0]) for data in missing]
        lengths = torch.tensor([w.numel() for w in waves], device=device)
        padded = torch.nn.utils.rnn.pad_sequence(waves, batch_first=True).to(device=device, dtype=dtype)
        codes, frames = encode(padded[:, None], lengths)
        if codes.ndim != 3 or codes.shape[0] != len(missing):
            raise ValueError("Expected codec output [batch, codebooks, frames]")
        counts = frames.reshape(-1).tolist()
        if len(counts) != len(missing) or not all(0 < n <= codes.shape[-1] for n in counts):
            raise ValueError("Invalid codec output lengths")
        return [row[:, : int(size)].to("cpu", copy=True) for row, size in zip(codes, counts, strict=True)]

    present = [data for data in references if data]
    encoded = iter(cache.get_many(present, compute) if present else ())
    return [next(encoded) if data else None for data in references]


def decode_audio8(model, codes):
    """Call the causal ArkTTS codec itself, bypassing its serial decode_audio wrapper."""
    import torch

    if isinstance(codes, (tuple, list)):
        if not codes or any(row is None for row in codes):
            raise ValueError("Missing codec frames")
        codes = torch.nn.utils.rnn.pad_sequence(
            [row.T for row in codes], batch_first=True, padding_value=-1
        ).transpose(1, 2)
    if codes.ndim != 3 or codes.shape[1] != model.config.num_codebooks:
        raise ValueError("Expected audio codes [batch, codebooks, frames]")
    valid = (codes >= 0).all(1)
    lengths = valid.sum(1)
    prefix = torch.arange(codes.shape[-1], device=codes.device) < lengths[:, None]
    if not valid.equal(prefix) or (lengths == 0).any():
        raise ValueError("Empty or noncontiguous audio codes")
    codec = model.load_codec(device=codes.device)
    # Right padding cannot affect valid samples of the causal convolution and attention stack.
    waves = codec.decode(codes.clamp_min(0))
    if waves.shape != (len(codes), 1, codes.shape[-1] * codec.frame_length):
        raise ValueError("Unexpected codec output shape")
    return waves[:, 0].float().cpu(), (lengths * codec.frame_length).tolist()
