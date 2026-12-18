"""Resolve Pocket TTS configuration paths against a local checkpoint."""

from __future__ import annotations

from pathlib import Path


def _rewrite_config_paths_local(obj: object, model_dir: Path, config_dir: Path) -> object:
    """Resolve/rewrite any weight or tokenizer paths in `config.yaml` strictly inside `model_dir`."""
    if isinstance(obj, dict):
        return {k: _rewrite_config_paths_local(v, model_dir, config_dir) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_rewrite_config_paths_local(v, model_dir, config_dir) for v in obj]
    if isinstance(obj, str):
        if obj.startswith(("hf://", "http://", "https://")):
            stripped = obj.split("@", 1)[0]
            rel_name = Path(stripped).name
            candidates = [model_dir / rel_name, config_dir / rel_name]
            matches = [p for p in candidates if p.is_file()]
            if not matches:
                matches = [p for p in model_dir.rglob(rel_name) if p.is_file()]
            if not matches:
                raise FileNotFoundError(
                    f"Pocket TTS config references remote URI {obj!r}, "
                    f"but local file {rel_name!r} was not found under {model_dir}"
                )
            return str(matches[0].resolve())
        if any(obj.endswith(ext) for ext in (".safetensors", ".pt", ".pth", ".bin", ".model", ".json")):
            candidate = Path(obj)
            if not candidate.is_absolute():
                for base in (config_dir, model_dir):
                    resolved = (base / candidate).resolve()
                    if resolved.is_file():
                        return str(resolved)
                raise FileNotFoundError(
                    f"Pocket TTS config references local file {obj!r}, not found under {model_dir}"
                )
            if not candidate.is_file():
                raise FileNotFoundError(f"Pocket TTS config references missing file: {candidate}")
    return obj
