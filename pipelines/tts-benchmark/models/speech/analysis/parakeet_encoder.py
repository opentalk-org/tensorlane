"""Batched Parakeet encoder with relative attention and masked convolutions."""

import torch


def encode(model, features, mask):
    """`model.get_audio_features(features, mask)`: projected encoder frames and their count per row.

    The same layers as `transformers`, with three changes that keep every value: positions are
    projected once for the batch, not once per row; the convolution module's pointwise convolutions
    are matrix products; and cuDNN is off, since it plans every new input shape on the host for
    longer than the batch runs on the GPU.
    """
    encoder = model.encoder
    with torch.backends.cudnn.flags(enabled=False):
        hidden = encoder.subsampling(features, mask) * encoder.input_scale
    valid = encoder._get_output_attention_mask(mask, target_length=hidden.shape[1])
    positions = encoder.encode_positions(hidden[:1])
    pairs = (valid[:, None, :] & valid[:, :, None])[:, None]
    for layer in encoder.layers:
        hidden = hidden + 0.5 * layer.feed_forward1(layer.norm_feed_forward1(hidden))
        hidden = hidden + attend(layer.self_attn, layer.norm_self_att(hidden), positions, pairs)
        hidden = hidden + convolve(layer.conv, layer.norm_conv(hidden), valid)
        hidden = hidden + 0.5 * layer.feed_forward2(layer.norm_feed_forward2(hidden))
        hidden = layer.norm_out(hidden)
    return model.encoder_projector(hidden), valid.sum(-1)


def attend(attention, hidden, positions, pairs):
    """Relative-position self-attention (Transformer-XL terms a-d) of `ParakeetEncoderAttention`."""
    rows, length, _ = hidden.shape
    heads, size = attention.bias_u.shape

    def split(value):
        return value.view(rows, -1, heads, size).transpose(1, 2)

    query, key, value = (
        split(proj(hidden)) for proj in (attention.q_proj, attention.k_proj, attention.v_proj)
    )
    relative = attention.relative_k_proj(positions).view(1, -1, heads, size).permute(0, 2, 3, 1)
    scores = (query + attention.bias_v[:, None]) @ relative
    shifted = torch.nn.functional.pad(scores, (1, 0)).view(rows, heads, -1, length)[:, :, 1:]
    bias = shifted.reshape(rows, heads, length, -1)[..., :length] * attention.scaling
    bias = bias.masked_fill(~pairs, torch.finfo(bias.dtype).min)
    output = torch.nn.functional.scaled_dot_product_attention(
        query + attention.bias_u[:, None],
        key,
        value,
        attn_mask=bias,
        scale=attention.scaling,
    )
    return attention.o_proj(output.transpose(1, 2).reshape(rows, length, -1))


def convolve(module, hidden, valid):
    """`ParakeetEncoderConvolutionModule` with its pointwise convolutions as matrix products."""
    first, second = module.pointwise_conv1, module.pointwise_conv2
    hidden = torch.nn.functional.glu(
        torch.nn.functional.linear(hidden, first.weight[..., 0], first.bias), dim=-1
    )
    hidden = hidden.masked_fill(~valid[:, :, None], 0.0).transpose(1, 2)
    with torch.backends.cudnn.flags(enabled=False):
        hidden = module.activation(module.norm(module.depthwise_conv(hidden)))
    return torch.nn.functional.linear(hidden.transpose(1, 2), second.weight[..., 0], second.bias)
