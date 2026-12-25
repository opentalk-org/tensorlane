"""Variable-length Kokoro 0.9.4 prosody, AdaIN decoder and harmonic iSTFT generator."""

import torch
from torch.nn import functional as F
from torch.nn.utils.rnn import pack_padded_sequence, pad_packed_sequence, pad_sequence

from .inference import torch_override


def valid(x, lengths):
    return torch.arange(x.size(-1), device=x.device)[None, None] < lengths[:, None, None]


def adain(layer, x, style, mask):
    """Exclude padding both from the temporal statistics and from subsequent convolutions."""
    x = x.float()
    count = mask.sum(-1, keepdim=True)
    mean = (x * mask).sum(-1, keepdim=True) / count
    centered = (x - mean) * mask
    variance = centered.square().sum(-1, keepdim=True) / count
    norm = layer.norm
    x = centered * torch.rsqrt(variance + norm.eps)
    if norm.affine:
        x = x * norm.weight[:, None] + norm.bias[:, None]
    gamma, beta = layer.fc(style).unsqueeze(-1).chunk(2, 1)
    return ((1 + gamma) * x + beta) * mask


def residual(layer, x, style, mask):
    h = layer.pool(layer.actv(adain(layer.norm1, x, style, mask)))
    if layer.upsample_type != "none":
        mask = mask.repeat_interleave(2, dim=-1)
    h = layer.conv1(h * mask)
    h = layer.conv2(layer.actv(adain(layer.norm2, h, style, mask)))
    return (h + layer._shortcut(x)) * (2**-0.5) * mask, mask


def prosody(predictor, frames, lengths, style):
    x = pack_padded_sequence(frames.transpose(1, 2), lengths.cpu(), batch_first=True, enforce_sorted=False)
    packed, _ = predictor.shared(x)
    shared, _ = pad_packed_sequence(packed, batch_first=True, total_length=frames.size(-1))

    def branch(blocks, projection):
        h = shared.transpose(1, 2)
        mask = valid(h, lengths)
        for block in blocks:
            h, mask = residual(block, h, style, mask)
        return projection(h) * mask

    return branch(predictor.F0, predictor.F0_proj), branch(predictor.N, predictor.N_proj)


def snake_block(layer, x, style, mask):
    for first, second, n1, n2, a1, a2 in zip(
        layer.convs1,
        layer.convs2,
        layer.adain1,
        layer.adain2,
        layer.alpha1,
        layer.alpha2,
        strict=True,
    ):
        h = adain(n1, x, style, mask)
        h = first(h + a1.reciprocal() * (a1 * h).sin().square())
        h = adain(n2, h, style, mask)
        x = x + second(h + a2.reciprocal() * (a2 * h).sin().square())
    return x * mask


def excitation(generator, f0, lengths, seeds):
    """Use the true sample count for each row's normal draw, including its vectorized RNG tail."""
    up = generator.f0_upsamp(f0).transpose(1, 2)
    streams = [torch.Generator(device=up.device).manual_seed(seed) for seed in seeds]
    samples = lengths.tolist()

    def uniform(batch, dim, device):
        if batch != len(streams):
            raise ValueError("unexpected Kokoro phase batch")
        return torch.stack([torch.rand(dim, device=device, generator=rng) for rng in streams])

    def noise(x):
        # SineGen's transposed harmonic channels have non-contiguous time steps.
        # Match randn_like's memory format as well as each true utterance extent.
        draws = []
        for size, rng in zip(samples, streams, strict=True):
            shape = (size, x.size(2))
            strides = (1, size) if x.stride(1) == 1 else (x.size(2), 1)
            draws.append(
                torch.empty_strided(shape, strides, device=x.device, dtype=x.dtype).normal_(generator=rng)
            )
        return pad_sequence(draws, batch_first=True)

    # Padded F0 is zero. Its accumulated phase stays at the final valid value
    # when linearly upsampling the last voiced frame.
    with torch_override(torch.rand, uniform), torch_override(torch.randn_like, noise):
        source, _, _ = generator.m_source(up)
    return source.squeeze(-1)


def spectrum(stft, x, lengths):
    """Reflect about each endpoint rather than the edge of the longest waveform."""
    n = stft.filter_length
    pos = torch.arange(-n // 2, x.size(1) + n // 2, device=x.device).abs()
    index = torch.minimum(pos, 2 * lengths[:, None] - 2 - pos).clamp_min(0)
    z = torch.stft(
        x.gather(1, index),
        n,
        stft.hop_length,
        stft.win_length,
        window=stft.window.to(x.device),
        center=False,
        return_complex=True,
    )
    return torch.cat([z.abs(), z.angle()], dim=1) * valid(z, lengths // stft.hop_length + 1)


def inverse(stft, x, lengths):
    """Overlap-add only true frames, including in the normalization envelope."""
    n, hop = stft.filter_length, stft.hop_length
    window = stft.window.to(x.device)[None, :, None]
    magnitude, phase = x.chunk(2, dim=1)
    frames = torch.fft.irfft(magnitude.exp() * torch.exp(phase.sin() * 1j), n=n, dim=1)
    mask = valid(x, lengths)

    def overlap(data):
        result = F.fold(data * mask, (1, (x.size(-1) - 1) * hop + n), (1, n), stride=(1, hop))
        return result[:, 0, 0, n // 2 : -n // 2]

    return overlap(frames * window) / overlap(window.square()).clamp_min(1e-8)


def decode(decoder, asr, f0, noise, style, lengths, seeds):
    low = decoder.F0_conv(f0)
    n = decoder.N_conv(noise)
    mask = valid(asr, lengths)
    x, mask = residual(decoder.encode, torch.cat([asr, low, n], 1), style, mask)
    skip = torch.cat([decoder.asr_res(asr), low, n], dim=1) * mask
    for block in decoder.decode:
        x, mask = residual(block, torch.cat([x, skip], 1), style, mask)

    gen = decoder.generator
    lengths = lengths * 2
    samples = lengths * int(gen.f0_upsamp.scale_factor)
    harmonic = spectrum(gen.stft, excitation(gen, f0, samples, seeds), samples)
    for i, up in enumerate(gen.ups):
        x = up(F.leaky_relu(x, negative_slope=0.1))
        lengths = lengths * up.stride[0]
        if i == gen.num_upsamples - 1:
            x = gen.reflection_pad(x)
            lengths = lengths + 1
        mask = valid(x, lengths)
        source = snake_block(gen.noise_res[i], gen.noise_convs[i](harmonic), style, mask)
        x = (x + source) * mask
        branches = gen.resblocks[i * gen.num_kernels : (i + 1) * gen.num_kernels]
        x = sum(snake_block(branch, x, style, mask) for branch in branches) / gen.num_kernels
    return inverse(gen.stft, gen.conv_post(F.leaky_relu(x)), lengths)
