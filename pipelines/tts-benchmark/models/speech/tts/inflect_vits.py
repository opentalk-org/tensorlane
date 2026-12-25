"""Inference for Inflect v2 checkpoints with deterministic durations and a VITS decoder.

Keep each sequence zero outside its own valid time span, including the intermediate
features of residual blocks. Otherwise the learned convolution biases in a padded
tail change the last samples of its valid audio.
"""

import math

import torch
from torch.nn import functional as F

from ...common.runtime import GenerationLimitError


class InflectVits:
    def __init__(self, path, config, device, dtype):
        self.config = config
        if config["use_sdp"] or config["resblock"] != "1" or config.get("decoder_alias_free"):
            raise ValueError("expected an Inflect v2 deterministic duration checkpoint")
        weights = torch.load(path, map_location="cpu", weights_only=True)["model"]
        self.w = {}
        for name, value in weights.items():
            if name.endswith(".weight_g"):
                continue
            if name.endswith(".weight_v"):
                name = name.removesuffix("_v")
                scale = weights[name + "_g"].float()
                value = F.normalize(value.float(), dim=(1, 2)) * scale
            self.w[name] = value.to(device=device, dtype=dtype)

    def conv(self, name, x, dilation=1):
        weight = self.w[name + ".weight"]
        return F.conv1d(
            x,
            weight,
            self.w.get(name + ".bias"),
            padding=dilation * (weight.size(-1) // 2),
            dilation=dilation,
        )

    def norm(self, name, x):
        return F.layer_norm(
            x.transpose(1, 2),
            (x.size(1),),
            self.w[name + ".gamma"],
            self.w[name + ".beta"],
        ).transpose(1, 2)

    def attention(self, x, valid, name):
        b, c, t = x.size()
        heads = self.config["n_heads"]
        q, k, v = [
            self.conv(f"{name}.conv_{key}", x).reshape(b, heads, c // heads, t).transpose(2, 3)
            for key in "qkv"
        ]
        q = q / math.sqrt(c // heads)
        rel_k, rel_v = self.w[name + ".emb_rel_k"], self.w[name + ".emb_rel_v"]
        window = rel_k.size(1) // 2
        pos = torch.arange(t, device=x.device)
        offset = pos[None, :] - pos[:, None] + window
        # Bucket all distances beyond the learned window into one zero vector.
        offset = offset.masked_fill((offset < 0) | (offset > 2 * window), 2 * window + 1)
        index = offset.expand(b, heads, t, t)
        bias = F.pad(q @ rel_k.transpose(-1, -2), (0, 1)).gather(-1, index)
        scores = q @ k.transpose(-1, -2) + bias
        probs = scores.masked_fill(~valid.unsqueeze(2), -torch.inf).softmax(-1)
        relative = probs.new_zeros(b, heads, t, 2 * window + 2).scatter_add_(-1, index, probs)
        y = probs @ v + relative[..., :-1] @ rel_v
        return self.conv(name + ".conv_o", y.transpose(2, 3).reshape(b, c, t))

    def encode(self, tokens, valid):
        x = F.embedding(tokens, self.w["enc_p.emb.weight"]).transpose(1, 2)
        x = x * math.sqrt(x.size(1)) * valid
        for i in range(self.config["n_layers"]):
            y = self.attention(x, valid, f"enc_p.encoder.attn_layers.{i}")
            x = self.norm(f"enc_p.encoder.norm_layers_1.{i}", x + y) * valid
            y = self.conv(f"enc_p.encoder.ffn_layers.{i}.conv_1", x).relu() * valid
            y = self.conv(f"enc_p.encoder.ffn_layers.{i}.conv_2", y)
            x = self.norm(f"enc_p.encoder.norm_layers_2.{i}", x + y) * valid
        return x, self.conv("enc_p.proj", x).chunk(2, dim=1)

    def durations(self, x, valid, speed):
        for i in (1, 2):
            x = self.norm(f"dp.norm_{i}", self.conv(f"dp.conv_{i}", x).relu()) * valid
        log_length = self.conv("dp.proj", x).float()
        return ((log_length.exp() * valid) / speed).ceil().long().squeeze(1)

    def reverse_flow(self, x, valid):
        # The four coupling layers alternate with channel flips.
        for layer in (6, 4, 2, 0):
            p = f"flow.flows.{layer}"
            left, right = x.flip(1).chunk(2, dim=1)
            h = self.conv(p + ".pre", left) * valid
            skip = 0
            for i in range(4):
                a, b = self.conv(f"{p}.enc.in_layers.{i}", h).chunk(2, dim=1)
                y = self.conv(f"{p}.enc.res_skip_layers.{i}", a.tanh() * b.sigmoid())
                if i < 3:
                    residual, y = y.chunk(2, dim=1)
                    h = (h + residual) * valid
                skip = skip + y
            x = torch.cat((left, right - self.conv(p + ".post", skip)), dim=1) * valid
        return x

    def decode(self, x, lengths):
        rates = self.config["upsample_rates"]
        dilations = self.config["resblock_dilation_sizes"]
        x = self.conv("dec.conv_pre", x)
        x *= torch.arange(x.size(2), device=x.device) < lengths[:, None, None]
        for stage, stride in enumerate(rates):
            name = f"dec.ups.{stage}"
            w = self.w[name + ".weight"]
            x = F.conv_transpose1d(
                F.leaky_relu(x, 0.1),
                w,
                self.w[name + ".bias"],
                stride=stride,
                padding=(w.size(-1) - stride) // 2,
            )
            lengths = lengths * stride
            valid = torch.arange(x.size(2), device=x.device) < lengths[:, None, None]
            x = x * valid
            result = 0
            for j, schedule in enumerate(dilations):
                part = x
                base = f"dec.resblocks.{stage * len(dilations) + j}"
                for k, dilation in enumerate(schedule):
                    y = self.conv(f"{base}.convs1.{k}", F.leaky_relu(part, 0.1), dilation) * valid
                    part = part + self.conv(f"{base}.convs2.{k}", F.leaky_relu(y, 0.1)) * valid
                result = result + part
            x = result / len(dilations)
        return self.conv("dec.conv_post", F.leaky_relu(x)).tanh()[:, 0], lengths

    def synthesize(self, sequences, seeds, speed, variation):
        device = self.w["enc_p.emb.weight"].device
        lengths = torch.tensor(list(map(len, sequences)), device=device)
        tokens = torch.nn.utils.rnn.pad_sequence(
            [torch.tensor(seq) for seq in sequences], batch_first=True
        ).to(device)
        valid = torch.arange(tokens.size(1), device=device) < lengths[:, None, None]
        encoded, (mean, log_scale) = self.encode(tokens, valid)
        ends = self.durations(encoded, valid, speed).cumsum(1)
        lengths = ends[:, -1]
        sizes = lengths.tolist()
        if min(sizes) < 1 or max(sizes) > 4000:
            raise GenerationLimitError("Inflect generated invalid acoustic frame counts")
        positions = torch.arange(max(sizes), device=device)
        valid = positions < lengths[:, None, None]
        index = torch.searchsorted(ends, positions.repeat(len(sizes), 1), right=True).clamp_max(
            tokens.size(1) - 1
        )
        index = index.unsqueeze(1).expand(-1, mean.size(1), -1)
        noise = torch.zeros(index.shape, device=device)
        for i, (seed, size) in enumerate(zip(seeds, sizes, strict=True)):
            generator = torch.Generator(device=device).manual_seed(seed)
            # The original prior is [time, channels] transposed before randn_like.
            # Preserve both its stride and the row's true size when drawing noise.
            shape = (mean.size(1), size)
            noise[i, :, :size] = torch.empty_strided(shape, (1, shape[0]), device=device).normal_(
                generator=generator
            )
        x = mean.gather(2, index).float() + log_scale.gather(2, index).float().exp() * noise * variation
        latent = self.reverse_flow(x.to(mean.dtype) * valid, valid)
        audio, samples = self.decode(latent, lengths)
        return [row[:n] for row, n in zip(audio.float().cpu().numpy(), samples.tolist(), strict=True)]
