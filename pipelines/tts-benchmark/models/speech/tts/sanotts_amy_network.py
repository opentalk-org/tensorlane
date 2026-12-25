"""Length-masked duration, acoustic and piperlite decoder stages for Sano Amy."""

_BANK_DIL1 = (1, 2, 3)
_BANK_DIL2 = (2, 6, 12)


def _silu(x):
    import numpy as np

    return x / (1.0 + np.exp(-x))


def _leaky_relu(x, slope: float):
    import numpy as np

    return np.where(x > 0.0, x, slope * x)


def _length_mask(lengths: list[int], max_len: int):
    import numpy as np

    pos = np.arange(max_len, dtype=np.int64)[None, :]
    lens = np.asarray(lengths, dtype=np.int64)[:, None]
    return (pos < lens).astype(np.float32)[:, None, :]  # [B, 1, max_len]


def _conv1d_same_batched(x, weight, bias, mask, dilation: int = 1):
    """Batched Conv1d with exact per-row zero-padding via `mask` (`[B, 1, T]`)."""
    import numpy as np

    x_masked = x * mask
    batch_size, in_ch, seq_len = x_masked.shape
    out_ch, in_ch_w, kernel_size = weight.shape
    if in_ch_w != in_ch:
        raise ValueError(f"conv1d_same: channel mismatch {in_ch_w} != {in_ch}")
    pad = dilation * (kernel_size // 2)
    out = np.broadcast_to(bias[None, :, None].astype(np.float32), (batch_size, out_ch, seq_len)).copy()
    for k in range(kernel_size):
        off = k * dilation - pad
        lo = max(0, -off)
        hi = min(seq_len, seq_len - off)
        if hi <= lo:
            continue
        out[:, :, lo:hi] += np.einsum("oi,bit->bot", weight[:, :, k], x_masked[:, :, lo + off : hi + off])
    return out * mask


def _conv1d_1x1_batched(x, weight, bias, mask):
    import numpy as np

    w = weight[:, :, 0] if weight.ndim == 3 else weight
    return (np.einsum("oi,bit->bot", w, x) + bias[None, :, None]) * mask


def _depthwise_conv1d_same_batched(x, weight, mask):
    import numpy as np

    if weight.ndim == 3:
        weight = weight[:, 0, :]
    x_masked = x * mask
    _, _, seq_len = x_masked.shape
    _, kernel_size = weight.shape
    pad = kernel_size // 2
    out = np.zeros_like(x_masked)
    for k in range(kernel_size):
        off = k - pad
        lo = max(0, -off)
        hi = min(seq_len, seq_len - off)
        if hi <= lo:
            continue
        out[:, :, lo:hi] += weight[None, :, k : k + 1] * x_masked[:, :, lo + off : hi + off]
    return out * mask


def _conv_transpose1d_batched(x, weight, bias, stride: int, padding: int, in_mask, out_mask):
    import numpy as np

    x_masked = x * in_mask
    batch_size, in_ch, seq_len = x_masked.shape
    in_ch_w, out_ch, kernel_size = weight.shape
    if in_ch_w != in_ch:
        raise ValueError(f"conv_transpose1d: channel mismatch {in_ch_w} != {in_ch}")
    out_len = (seq_len - 1) * stride - 2 * padding + kernel_size
    out = np.broadcast_to(bias[None, :, None].astype(np.float32), (batch_size, out_ch, out_len)).copy()
    for k in range(kernel_size):
        shift = k - padding
        if shift >= out_len:
            continue
        t_lo = 0 if shift >= 0 else (-shift + stride - 1) // stride
        t_hi = min((out_len - 1 - shift) // stride + 1, seq_len)
        if t_hi <= t_lo:
            continue
        count = t_hi - t_lo
        j_start = t_lo * stride + shift
        j_end = j_start + (count - 1) * stride + 1
        contrib = np.einsum("io,bit->bot", weight[:, :, k], x_masked[:, :, t_lo:t_hi])
        out[:, :, j_start:j_end:stride] += contrib
    return out * out_mask


def _residual_conv_block_batched(x, tensors, prefix: str, mask):
    scale = float(tensors[f"{prefix}.scale"][0])
    t = _conv1d_same_batched(x, tensors[f"{prefix}.net.0.weight"], tensors[f"{prefix}.net.0.bias"], mask)
    t = _silu(t) * mask
    u = _conv1d_same_batched(t, tensors[f"{prefix}.net.2.weight"], tensors[f"{prefix}.net.2.bias"], mask)
    return (x + scale * u) * mask


def _duration_forward_batched(tensors, config, id_list: list, length_scale: float) -> list:
    import numpy as np
    from sanotts.models import clamp_ids_to_vocab, linspace01

    architecture = str(config.get("architecture") or "")
    if architecture != "duration_conv":
        raise NotImplementedError(f"unsupported duration architecture: {architecture!r}")

    vocab_size = int(config["vocab_size"])
    hidden = int(config["hidden"])
    depth = int(config["depth"])
    max_tokens = int(config["max_tokens"])
    max_duration = int(config["max_duration"])
    embed = tensors["embedding.weight"]
    if embed.shape != (vocab_size, hidden):
        raise RuntimeError(f"duration embedding shape {embed.shape} != config ({vocab_size}, {hidden})")

    clamped = [clamp_ids_to_vocab(ids, vocab_size, label="duration") for ids in id_list]
    lengths = [int(ids.shape[0]) for ids in clamped]
    if any(n <= 0 for n in lengths):
        raise ValueError("duration_forward: empty id sequence")

    batch_size = len(clamped)
    max_n = max(lengths)
    mask = _length_mask(lengths, max_n)
    feat_in = np.zeros((batch_size, hidden + 3, max_n), dtype=np.float32)
    log_max = np.log1p(np.float64(max_tokens))
    for b, (ids, n) in enumerate(zip(clamped, lengths, strict=True)):
        feat_in[b, :hidden, :n] = embed[ids].T
        feat_in[b, hidden, :n] = linspace01(n)
        feat_in[b, hidden + 1, :n] = np.float32(np.log1p(np.float64(n)) / log_max)
        feat_in[b, hidden + 2, :n] = 1.0

    x = _conv1d_1x1_batched(feat_in, tensors["input_proj.weight"], tensors["input_proj.bias"], mask)
    for i in range(depth):
        x = _residual_conv_block_batched(x, tensors, f"blocks.{i}", mask)

    log_dur = _conv1d_1x1_batched(x, tensors["output.weight"], tensors["output.bias"], mask)[:, 0, :]
    durs: list = []
    for b, n in enumerate(lengths):
        d = np.exp(log_dur[b, :n])
        d = np.clip(d, 1.0, None)
        d = np.round(d * float(length_scale))
        d = np.clip(d, 1.0, float(max_duration))
        durs.append(d.astype(np.int64))
    return durs


def _output_adapter_batched(latent, tensors, config, mask, prefix: str = "adapter."):
    import numpy as np

    mode = str(config.get("mode") or "affine")
    channels = int(latent.shape[1])
    start = int(config.get("start_channel") or 0)
    end = int(config.get("end_channel") or channels)
    if start < 0 or end > channels or start >= end:
        raise ValueError(f"invalid adapter slice {start}:{end} for {channels} channels")

    x = latent[:, start:end, :]
    if mode in {"depthwise", "depthwise_lowrank"}:
        x = _depthwise_conv1d_same_batched(x, tensors[f"{prefix}depthwise.weight"], mask)
    if mode in {"lowrank", "depthwise_lowrank"}:
        down_w = tensors[f"{prefix}lowrank_down.weight"].reshape(
            tensors[f"{prefix}lowrank_down.weight"].shape[:2]
        )
        up_w = tensors[f"{prefix}lowrank_up.weight"].reshape(tensors[f"{prefix}lowrank_up.weight"].shape[:2])
        down = _conv1d_1x1_batched(x, down_w, tensors[f"{prefix}lowrank_down.bias"], mask)
        x = (
            x + _conv1d_1x1_batched(np.tanh(down) * mask, up_w, tensors[f"{prefix}lowrank_up.bias"], mask)
        ) * mask
    elif mode not in {"affine", "depthwise"}:
        raise NotImplementedError(f"unsupported output adapter mode: {mode!r}")

    adapted = (
        x * tensors[f"{prefix}scale"].reshape(1, -1, 1) + tensors[f"{prefix}bias"].reshape(1, -1, 1)
    ) * mask
    if start == 0 and end == channels:
        return adapted
    out = latent.copy()
    out[:, start:end, :] = adapted
    return out * mask


def _acoustic_forward_batched(tensors, config, id_list: list, dur_list: list):
    import numpy as np
    from sanotts.models import clamp_ids_to_vocab, linspace01

    architecture = str(config.get("architecture") or "")
    adapter_config = None
    if architecture == "calibrated":
        base_config = config.get("base_config")
        adapter_config = config.get("output_adapter")
        if not isinstance(base_config, dict) or not isinstance(adapter_config, dict):
            raise ValueError("calibrated config needs base_config and output_adapter")
        config = base_config
        architecture = str(config.get("architecture") or "")
        tensors = {
            name[len("base.") :]: value for name, value in tensors.items() if name.startswith("base.")
        } | {name: value for name, value in tensors.items() if name.startswith("adapter.")}
    if architecture != "token_context":
        raise NotImplementedError(f"unsupported acoustic architecture: {architecture!r}")

    vocab_size = int(config["vocab_size"])
    hidden = int(config["hidden"])
    depth = int(config["depth"])
    token_depth = int(config["token_depth"])
    out_channels = int(config["out_channels"])
    embed = tensors["embedding.weight"]

    clamped = [clamp_ids_to_vocab(ids, vocab_size, label="acoustic") for ids in id_list]
    tok_lens = [int(ids.shape[0]) for ids in clamped]
    frame_lens = [int(np.asarray(d, dtype=np.int64).sum()) for d in dur_list]
    batch_size = len(clamped)
    max_n = max(tok_lens)
    tok_mask = _length_mask(tok_lens, max_n)

    tok_in = np.zeros((batch_size, hidden + 2, max_n), dtype=np.float32)
    for b, (ids, durs, n) in enumerate(zip(clamped, dur_list, tok_lens, strict=True)):
        durs_f = np.asarray(durs, dtype=np.float64)
        max_d = max(float(durs_f.max()), 1.0)
        tok_in[b, :hidden, :n] = embed[ids].T
        tok_in[b, hidden, :n] = linspace01(n)
        tok_in[b, hidden + 1, :n] = (np.log1p(durs_f) / np.log1p(max_d)).astype(np.float32)

    token_x = _conv1d_1x1_batched(
        tok_in,
        tensors["token_input_proj.weight"],
        tensors["token_input_proj.bias"],
        tok_mask,
    )
    for i in range(token_depth):
        token_x = _residual_conv_block_batched(token_x, tensors, f"token_blocks.{i}", tok_mask)

    max_f = max(frame_lens)
    frame_mask = _length_mask(frame_lens, max_f)
    frame_in = np.zeros((batch_size, hidden + 3, max_f), dtype=np.float32)
    for b, (durs, n, f_len) in enumerate(zip(dur_list, tok_lens, frame_lens, strict=True)):
        d_arr = np.asarray(durs, dtype=np.int64)
        frame_in[b, :hidden, :f_len] = np.repeat(token_x[b, :, :n], d_arr, axis=1)
        frame_in[b, hidden, :f_len] = linspace01(f_len)
        token_count = max(n - 1, 1)
        pos = 0
        for tok_idx in range(n):
            d = int(d_arr[tok_idx])
            if d <= 0:
                continue
            frame_in[b, hidden + 1, pos : pos + d] = np.float32(float(tok_idx) / float(token_count))
            if d > 1:
                frame_in[b, hidden + 2, pos : pos + d] = (
                    np.arange(d, dtype=np.float64) / np.float64(d - 1)
                ).astype(np.float32)
            pos += d

    x = _conv1d_1x1_batched(
        frame_in,
        tensors["frame_input_proj.weight"],
        tensors["frame_input_proj.bias"],
        frame_mask,
    )
    for i in range(depth):
        x = _residual_conv_block_batched(x, tensors, f"frame_blocks.{i}", frame_mask)

    latent = _conv1d_1x1_batched(x, tensors["output.weight"], tensors["output.bias"], frame_mask)
    if latent.shape[1] != out_channels:
        raise RuntimeError("acoustic_forward: unexpected output channel count")
    if adapter_config is not None:
        latent = _output_adapter_batched(latent, tensors, adapter_config, frame_mask)
    return latent.astype(np.float32), frame_lens


def _residual_bank_batched(x, tensors, prefix: str, branches: list[int], mask):
    import numpy as np

    acc = np.zeros_like(x)
    for branch in branches:
        d1 = _BANK_DIL1[branch]
        d2 = _BANK_DIL2[branch]
        t = _leaky_relu(x, 0.1) * mask
        u = _conv1d_same_batched(
            t,
            tensors[f"{prefix}.blocks.{branch}.conv1.weight"],
            tensors[f"{prefix}.blocks.{branch}.conv1.bias"],
            mask,
            dilation=d1,
        )
        y1 = (u + x) * mask
        t2 = _leaky_relu(y1, 0.1) * mask
        u2 = _conv1d_same_batched(
            t2,
            tensors[f"{prefix}.blocks.{branch}.conv2.weight"],
            tensors[f"{prefix}.blocks.{branch}.conv2.bias"],
            mask,
            dilation=d2,
        )
        acc += (u2 + y1) * mask
    return (acc / float(len(branches))) * mask


def _decoder_forward_batched(tensors, config, latent, frame_lens: list[int]) -> list:
    import numpy as np

    if str(config.get("variant") or "") != "piperlite":
        raise NotImplementedError(f"unsupported decoder variant: {config.get('variant')!r}")
    if str(config.get("activation") or "leaky_relu") != "leaky_relu":
        raise NotImplementedError("only activation='leaky_relu' decoders are implemented")
    if float(config.get("pre_tanh_repair_channels") or 0) > 0:
        raise NotImplementedError("pre_tanh_repair is not implemented")
    if int(config.get("res_layers") or 1) != 1:
        raise NotImplementedError("only res_layers=1 is implemented")

    cur_lens = list(frame_lens)
    cur_mask = _length_mask(cur_lens, int(latent.shape[2]))
    x = _conv1d_same_batched(latent, tensors["pre.weight"], tensors["pre.bias"], cur_mask)

    stage_specs = [
        (8, 4, "up0", "res0.0", config.get("stage0_branches")),
        (8, 4, "up1", "res1.0", config.get("stage1_branches")),
        (4, 2, "up2", "res2.0", config.get("stage2_branches")),
    ]
    for up_s, up_p, up_name, bank_prefix, branches in stage_specs:
        branch_list = [0, 1, 2] if branches is None else list(branches)
        x = _leaky_relu(x, 0.1) * cur_mask
        next_lens = [length * up_s for length in cur_lens]
        w = tensors[f"{up_name}.weight"]
        out_len = (int(x.shape[2]) - 1) * up_s - 2 * up_p + int(w.shape[2])
        next_mask = _length_mask(next_lens, out_len)
        x = _conv_transpose1d_batched(
            x,
            w,
            tensors[f"{up_name}.bias"],
            stride=up_s,
            padding=up_p,
            in_mask=cur_mask,
            out_mask=next_mask,
        )
        cur_lens = next_lens
        cur_mask = next_mask
        x = _residual_bank_batched(x, tensors, bank_prefix, branch_list, cur_mask)

    x = _leaky_relu(x, 0.01) * cur_mask
    audio = _conv1d_same_batched(x, tensors["post.weight"], tensors["post.bias"], cur_mask)
    audio = np.tanh(audio).astype(np.float32) * cur_mask

    pf_channels = int(config.get("post_filter_channels") or 0)
    if pf_channels > 0:
        pf_layers = int(config.get("post_filter_layers") or 0)
        pf_scale = float(config.get("post_filter_scale") or 0.0)
        r = _conv1d_same_batched(
            audio,
            tensors["post_filter.in_conv.weight"],
            tensors["post_filter.in_conv.bias"],
            cur_mask,
        )
        for layer in range(pf_layers):
            unit_scale = float(tensors[f"post_filter.units.{layer}.scale"][0])
            t = _leaky_relu(r, 0.1) * cur_mask
            u = _conv1d_same_batched(
                t,
                tensors[f"post_filter.units.{layer}.conv1.weight"],
                tensors[f"post_filter.units.{layer}.conv1.bias"],
                cur_mask,
                dilation=1 + layer,
            )
            t2 = _leaky_relu(u, 0.1) * cur_mask
            u2 = _conv1d_same_batched(
                t2,
                tensors[f"post_filter.units.{layer}.conv2.weight"],
                tensors[f"post_filter.units.{layer}.conv2.bias"],
                cur_mask,
                dilation=1,
            )
            r = (r + unit_scale * u2) * cur_mask
        pf_out = _conv1d_same_batched(
            r,
            tensors["post_filter.out_conv.weight"],
            tensors["post_filter.out_conv.bias"],
            cur_mask,
        )
        audio = np.tanh(audio + pf_scale * pf_out).astype(np.float32) * cur_mask

    return [np.clip(audio[b, 0, : cur_lens[b]], -1.0, 1.0).astype(np.float32) for b in range(len(cur_lens))]
