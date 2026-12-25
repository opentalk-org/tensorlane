"""Variable-length XTTS HiFi-GAN. Mask each convolution to stop padding bias at row boundaries."""


def interpolate_valid(x, lengths, scale):
    """Match scale_factor linear interpolation with align_corners=False for each valid extent."""
    import torch

    out = torch.floor(lengths.double() * scale).long()
    t = torch.arange(int(out.max()), device=x.device)
    offset = ((t.double() + 0.5) / scale - 0.5).clamp_min(0)
    left = offset.long().minimum(lengths[:, None] - 1)
    right = (left + 1).minimum(lengths[:, None] - 1)
    size = (-1, x.shape[1], -1)
    low = x.gather(2, left[:, None].expand(*size))
    high = x.gather(2, right[:, None].expand(*size))
    y = torch.lerp(low, high, offset.frac().to(x.dtype))
    return y.masked_fill(t >= out[:, None, None], 0), out


def _residual(block, x, mask):
    from torch.nn import functional as F

    if hasattr(block, "convs1"):
        for first, second in zip(block.convs1, block.convs2, strict=True):
            y = first(F.leaky_relu(x, 0.1)) * mask
            x = x + second(F.leaky_relu(y, 0.1)) * mask
    else:
        for conv in block.convs:
            x = x + conv(F.leaky_relu(x, 0.1)) * mask
    return x


def decode(decoder, latents, speakers):
    """Interpolate, upsample and vocode all sentences jointly with their own speaker vectors."""
    import torch
    from torch.nn import functional as F

    if not latents or len(latents) != len(speakers) or min(map(len, latents)) <= 0:
        raise ValueError("Invalid XTTS sentence batch")
    x = torch.nn.utils.rnn.pad_sequence(latents, batch_first=True).transpose(1, 2).float()
    lengths = torch.tensor(list(map(len, latents)), device=x.device)
    g = torch.cat(speakers, dim=0).to(x)
    for scale in (
        decoder.ar_mel_length_compression / decoder.output_hop_length,
        decoder.output_sample_rate / decoder.input_sample_rate,
    ):
        if scale != 1:
            x, lengths = interpolate_valid(x, lengths, scale)

    net = decoder.waveform_decoder
    x = net.conv_pre(x) + net.cond_layer(g)
    x = x.masked_fill(torch.arange(x.shape[-1], device=x.device) >= lengths[:, None, None], 0)
    for i, up in enumerate(net.ups):
        x = up(F.leaky_relu(x, 0.1))
        lengths = (
            (lengths - 1) * up.stride[0]
            - 2 * up.padding[0]
            + up.dilation[0] * (up.kernel_size[0] - 1)
            + up.output_padding[0]
            + 1
        )
        if net.cond_in_each_up_layer:
            x = x + net.conds[i](g)
        mask = torch.arange(x.shape[-1], device=x.device) < lengths[:, None, None]
        x = x * mask
        x = (
            sum(_residual(net.resblocks[i * net.num_kernels + j], x, mask) for j in range(net.num_kernels))
            / net.num_kernels
        )
    waves = torch.tanh(net.conv_post(F.leaky_relu(x)))[:, 0]
    return [wave[:length] for wave, length in zip(waves, lengths.tolist(), strict=True)]
