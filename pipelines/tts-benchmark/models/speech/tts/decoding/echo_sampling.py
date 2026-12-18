"""Echo diffusion conditioning, guidance and latent endpoint detection."""

_MAX_TEXT_LENGTH = 768


def _normalize_text(text: str) -> str:
    text = text.replace("\u2026", "...")
    text = text.replace("\u2019", "'")
    text = text.replace("\u201d", '"')
    text = text.replace("\n", " ")
    text = text.replace(":", ",")
    text = text.replace(";", ",")
    text = text.replace("\u2014", ", ")
    if not text.startswith("[") and not text.startswith("(") and "S1" not in text and "S2" not in text:
        text = "[S1] " + text
    return text


def _encode_texts_batched(texts: list[str], device):
    import torch

    encoded = []
    for row, text in enumerate(texts):
        data = _normalize_text(text).encode("utf-8")
        if len(data) + 1 > _MAX_TEXT_LENGTH:
            raise ValueError(
                f"Echo-TTS row {row} has {len(data)} normalized UTF-8 bytes, "
                f"exceeding the {_MAX_TEXT_LENGTH - 1}-byte limit"
            )
        encoded.append([0, *data])
    max_len = max(len(seq) for seq in encoded)
    tokens = torch.zeros((len(texts), max_len), dtype=torch.int32)
    mask = torch.zeros((len(texts), max_len), dtype=torch.bool)
    for i, seq in enumerate(encoded):
        tokens[i, : len(seq)] = torch.tensor(seq, dtype=torch.int32)
        mask[i, : len(seq)] = True
    return tokens.to(device), mask.to(device)


def _concat_kv_caches(*caches):
    import torch

    return [
        (
            torch.cat([c[layer][0] for c in caches], dim=0),
            torch.cat([c[layer][1] for c in caches], dim=0),
        )
        for layer in range(len(caches[0]))
    ]


def _multiply_kv_cache(cache, scale: float, max_layers: int | None) -> None:
    num_layers = len(cache) if max_layers is None else min(max_layers, len(cache))
    for i in range(num_layers):
        k, v = cache[i]
        k.mul_(scale)
        v.mul_(scale)


def _temporal_score_rescale(v_pred, x_t, t: float, rescale_k: float, rescale_sigma: float):
    if t < 1.0:
        snr = (1.0 - t) ** 2 / (t**2)
        ratio = (snr * rescale_sigma**2 + 1.0) / (snr * rescale_sigma**2 / rescale_k + 1.0)
        return (1.0 / (1.0 - t)) * (ratio * ((1.0 - t) * v_pred + x_t) - x_t)
    return v_pred


def _find_flattening_point(latent, window_size: int = 20, std_threshold: float = 0.05) -> int:
    import torch

    length = int(latent.shape[0])
    padded = torch.cat(
        [
            latent.float(),
            torch.zeros(window_size, latent.shape[1], device=latent.device),
        ]
    )
    windows = padded.unfold(0, window_size, 1)[:length]
    win_std = windows.std(dim=(1, 2))
    win_mean = windows.mean(dim=(1, 2))
    hits = ((win_std < std_threshold) & (win_mean.abs() < 0.1)).nonzero(as_tuple=False)
    return int(hits[0, 0].item()) if hits.numel() > 0 else length
