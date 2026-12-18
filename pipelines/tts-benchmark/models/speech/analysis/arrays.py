"""Portable, typed raw predictions for reuse without loading a model."""

from io import BytesIO

import numpy as np


def save(array):
    data = BytesIO()
    np.save(data, array, allow_pickle=False)
    return data.getvalue()


def read(data):
    return np.load(BytesIO(data), allow_pickle=False)


def checked(items, results):
    for _, r in zip(items, results, strict=True):
        if r.status == "error":
            raise ValueError(r.error)
        yield r


def embeddings(net, audio):
    indices = [i for i, wav in enumerate(audio) if wav is not None]
    output = [([], b"")] * len(audio)
    if indices:
        values = [audio[i] for i in indices]
        for i, r in zip(indices, checked(values, net(values)), strict=True):
            output[i] = (r.embedding.tolist(), save(r.windows))
    return output
