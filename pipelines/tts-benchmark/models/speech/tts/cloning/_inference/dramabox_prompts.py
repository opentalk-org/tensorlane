"""DramaBox Gemma prompt encoding and offload between batches."""

from collections import OrderedDict

_MAX_PROMPT_CACHE = 64


def _host(module):
    """A module's weights, each with a copy in host memory that stays there."""
    return [(weight, weight.data.cpu()) for weight in (*module.parameters(), *module.buffers())]


def _place(weights, device=None):
    """Puts the weights on a device, or back on their host copies without extra allocations."""
    for weight, host in weights:
        weight.data = host if device is None else host.to(device)


class _Prompts:
    """Bounded CPU-offloaded prompt encoder cache. Gemma (8 GB) and the transformer (7 GB)
    take turns on the GPU: Gemma is moved to GPU only while encoding unseen prompts in one batch."""

    def __init__(self, server):
        self.device = server.device
        self.encode = server._prompt_encoder
        self.transformer = _host(server._velocity_model)
        self.known: OrderedDict[str, object] = OrderedDict()

    def _to_cpu(self, value):
        if hasattr(value, "cpu"):
            return value.cpu()
        if isinstance(value, tuple):
            return tuple(self._to_cpu(v) for v in value)
        if isinstance(value, list):
            return [self._to_cpu(v) for v in value]
        if isinstance(value, dict):
            return {k: self._to_cpu(v) for k, v in value.items()}
        return value

    def _to_device(self, value):
        if hasattr(value, "to"):
            return value.to(self.device)
        if isinstance(value, tuple):
            return tuple(self._to_device(v) for v in value)
        if isinstance(value, list):
            return [self._to_device(v) for v in value]
        if isinstance(value, dict):
            return {k: self._to_device(v) for k, v in value.items()}
        return value

    def __call__(self, prompts, **_):
        import torch

        missing = [prompt for prompt in dict.fromkeys(prompts) if prompt not in self.known]
        batch_encoded: dict[str, object] = {}
        if missing:
            try:
                _place(self.transformer)
                _place(self.encode.gemma, self.device)
                with torch.inference_mode():
                    encoded_batch = self.encode(missing)
                    for prompt, encoded in zip(missing, encoded_batch, strict=True):
                        batch_encoded[prompt] = self._to_cpu(encoded)
            finally:
                _place(self.encode.gemma)
                if str(self.device).startswith("cuda"):
                    torch.cuda.empty_cache()
                _place(self.transformer, self.device)

        results = []
        for prompt in prompts:
            if prompt in batch_encoded:
                cpu_val = batch_encoded[prompt]
            else:
                self.known.move_to_end(prompt)
                cpu_val = self.known[prompt]
            results.append(self._to_device(cpu_val))

        # Populate bounded LRU cache after extracting all current-batch results (safe for >64 prompts).
        for prompt, cpu_val in batch_encoded.items():
            self.known[prompt] = cpu_val
            self.known.move_to_end(prompt)
            if len(self.known) > _MAX_PROMPT_CACHE:
                self.known.popitem(last=False)
        return results
