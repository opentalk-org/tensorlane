"""WeSpeaker ResNet34-LM embeddings with the same CPU and CUDA preprocessing."""

import numpy as np

MODEL_ID = "Wespeaker/wespeaker-voxceleb-resnet34-LM"
MODEL_REVISION = "f0c48c298fd835726c27956a5d617bad7115627e"


class WeSpeaker:
    def __init__(self, config):
        import onnxruntime as ort
        import torch
        from huggingface_hub import hf_hub_download

        model = config.get("speaker_model", MODEL_ID)
        if model != MODEL_ID:
            raise ValueError("Voice similarity uses WeSpeaker ResNet34-LM")
        self.device = config.get("device", "cpu")
        torch.set_num_threads(config.get("threads", 4))
        options = ort.SessionOptions()
        options.intra_op_num_threads = config.get("threads", 4)
        providers = ["CPUExecutionProvider"]
        if self.device == "cuda":
            if not torch.cuda.is_available():
                raise RuntimeError("CUDA was requested but is unavailable")
            ort.preload_dlls()
            providers.insert(
                0, ("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC", "use_tf32": "0"})
            )
        path = hf_hub_download(
            model, "voxceleb_resnet34_LM.onnx", revision=config.get("speaker_revision", MODEL_REVISION)
        )
        self.model = ort.InferenceSession(path, sess_options=options, providers=providers)
        if self.device == "cuda" and self.model.get_providers()[0] != "CUDAExecutionProvider":
            raise RuntimeError("WeSpeaker failed to initialize CUDAExecutionProvider")
        self.model.disable_fallback()
        self.provider = self.model.get_providers()[0]
        self.input = self.model.get_inputs()[0].name

    def features(self, audio):
        import torch
        import torchaudio

        audio = np.asarray(audio, dtype=np.float32)
        audio = np.pad(audio, (0, max(0, 8000 - len(audio))))
        features = torchaudio.compliance.kaldi.fbank(
            torch.from_numpy(audio).unsqueeze(0) * 32768,
            num_mel_bins=80,
            frame_length=25,
            frame_shift=10,
            sample_frequency=16000,
            window_type="hamming",
            dither=0,
        )
        return (features - features.mean(dim=0)).numpy()

    def embeddings(self, audio):
        if not audio:
            return np.empty((0, 256), dtype=np.float32)
        features = [self.features(wave) for wave in audio]
        groups = {}
        for i, feature in enumerate(features):
            groups.setdefault(feature.shape, []).append(i)
        ordered = [None] * len(features)
        for indices in groups.values():
            for start in range(0, len(indices), 32):
                selected = indices[start : start + 32]
                batch = np.stack([features[i] for i in selected])
                for i, vector in zip(selected, self.model.run(None, {self.input: batch})[0], strict=True):
                    ordered[i] = vector
        vectors = [np.stack(ordered)]
        result = np.concatenate(vectors).astype(np.float32)
        norms = np.linalg.norm(result, axis=1, keepdims=True)
        if not np.isfinite(result).all() or np.any(norms < 1e-8):
            raise ValueError("Invalid WeSpeaker embedding")
        return result / norms

    def embedding(self, audio):
        return self.embeddings([audio])[0]
