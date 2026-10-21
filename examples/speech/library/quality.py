"""Video ranking, MOS scoring, voice/style classifiers and their trainers."""
import json
from pathlib import Path
from .audio import normalize, prosody
from .files import materialize, output_path
from .learning import fit, seed_all, value
from .types import Audio, Checkpoint, Labels, Model, Prosody, from_row


def rate_video(title: str, description: str, duration: float) -> float:
    """Cheap metadata-only speech-source ranking, not an audio quality estimate."""
    text = f"{title} {description}".casefold()
    positive = any(word in text for word in ("interview", "audiobook", "lecture", "podcast", "speech"))
    negative = any(word in text for word in ("music video", "instrumental", "karaoke"))
    return max(0., min(1., .45 + .35*positive + .15*(duration >= 300) - .5*negative))


class MOS:
    """Batched NISQA quality scores (1-5). NISQA loads its weights once; each batch is
    scored as a directory through NISQA's dataset loader."""
    def __init__(self, model: Model):
        if model.backend != "nisqa":
            raise ValueError("MOS requires backend='nisqa' and a local NISQA weights file")
        self.model, self.scorer = model, None

    def __call__(self, audio: list[Audio]) -> list[float]:
        folder = output_path("").parent
        names = []
        for index, item in enumerate(audio):
            name = f"{index}.wav"
            (folder/name).symlink_to(Path(from_row(Audio, item).data).resolve())
            names.append(name)
        args = {"mode": "predict_dir", "pretrained_model": materialize(self.model),
                "data_dir": str(folder), "output_dir": None, "csv_file": None, "csv_deg": None,
                "tr_bs_val": len(names), "tr_num_workers": 0, "ms_channel": None,
                "tr_device": self.model.config.get("device", "cpu"), "tr_parallel": False}
        if self.scorer is None:
            from nisqa.NISQA_model import nisqaModel
            self.scorer = nisqaModel(args)
        else:
            self.scorer.args.update(args)
            self.scorer._loadDatasets()     # NISQA internals: new files, same loaded model
        result = self.scorer.predict()
        scores = dict(zip(result["deg"], result["mos_pred"]))
        return [float(scores[name]) for name in names]


# ── prosody classifiers: trained by train_voice / train_style, served by Classifier ──
def _label(task: str, raw, aliases: dict) -> str | None:
    if raw is None or raw == "":
        return None
    if task == "age" and (isinstance(raw, (int, float)) or str(raw).isdigit()):
        return f"{int(float(raw))//10*10}s"          # numeric ages become decades: 34 → "30s"
    text = str(raw).strip().casefold()
    return aliases.get(text, text)


def _network(inputs: int, heads: dict, width: int):
    from torch import nn

    class ProsodyNet(nn.Module):
        def __init__(self):
            super().__init__()
            self.body = nn.Sequential(nn.LayerNorm(inputs), nn.Linear(inputs, width), nn.GELU(),
                                      nn.Linear(width, width), nn.GELU())
            self.heads = nn.ModuleDict({name: nn.Linear(width, size) for name, size in heads.items()})

        def forward(self, x):
            hidden = self.body(x)
            return {name: head(hidden) for name, head in self.heads.items()}
    return ProsodyNet()


def _load_classifier(model: Model):
    """(net, architecture) for a prosody-classifier location, or a new one from config."""
    import torch
    path = Path(model.location)
    if (path/"architecture.json").is_file():
        architecture = json.loads((path/"architecture.json").read_text())
    elif str(model.location) == "new":
        architecture = {"labels": model.config["labels"],
                        "speaker_buckets": model.config.get("speaker_buckets", 0),
                        "width": model.config.get("width", 64)}
    else:
        raise FileNotFoundError(f"Prosody classifier not found: {model.location}")
    heads = {task: len(names) for task, names in architecture["labels"].items()}
    if architecture["speaker_buckets"]:
        heads["speaker"] = architecture["speaker_buckets"]
    net = _network(len(Prosody.__dataclass_fields__), heads, architecture["width"])
    if (path/"weights.pt").is_file():
        net.load_state_dict(torch.load(path/"weights.pt", map_location="cpu", weights_only=True))
    return net, architecture


def _train_classifier(examples, initial_checkpoint: Checkpoint, learning_rate, steps, seed,
                      objective):
    import hashlib
    import torch
    seed_all(seed)
    net, architecture = _load_classifier(initial_checkpoint.model)
    aliases = initial_checkpoint.model.config.get("aliases", {})
    index = {task: {name: i for i, name in enumerate(names)}
             for task, names in architecture["labels"].items()}

    def loss(model, row):
        device = next(model.parameters()).device
        x = torch.tensor([from_row(Prosody, value(row, "features")).vector()], device=device)
        outputs = model(x)
        total = 0. * sum(o.sum() for o in outputs.values())   # rows without labels add nothing
        for task, names in index.items():
            label = _label(task, value(row, task), aliases)
            if label in names:
                total = total + torch.nn.functional.cross_entropy(
                    outputs[task], torch.tensor([names[label]], device=device))
        speaker = value(row, "speaker") if "speaker" in outputs else None
        if speaker:    # auxiliary speaker head: the shared layers learn timbre
            bucket = int(hashlib.sha256(str(speaker).encode()).hexdigest(), 16) % architecture["speaker_buckets"]
            total = total + torch.nn.functional.cross_entropy(
                outputs["speaker"], torch.tensor([bucket], device=device))
        return total

    def save(path):
        (Path(path)/"architecture.json").write_text(json.dumps(architecture))
        torch.save(net.state_dict(), Path(path)/"weights.pt")

    return (yield from fit(net, examples, None, initial_checkpoint, learning_rate, steps, seed,
                           loss, save, "prosody-classifier", objective))


def train_voice(examples, initial_checkpoint: Checkpoint, learning_rate: float, steps: int,
                seed: int):
    """Voice classifier on prosody features. Rows: features, age, gender, speaker.
    Label names come from initial_checkpoint config["labels"] ({"age": [...], "gender": [...]});
    speaker_buckets > 0 adds a hashed speaker head (timbre), used only in training."""
    return (yield from _train_classifier(examples, initial_checkpoint, learning_rate, steps,
                                         seed, "voice-prosody-v1"))


def train_style(examples, initial_checkpoint: Checkpoint, learning_rate: float, steps: int,
                seed: int):
    """Style classifier on prosody features. Rows: features, emotion.
    Label names come from initial_checkpoint config["labels"] ({"emotion": [...]})."""
    return (yield from _train_classifier(examples, initial_checkpoint, learning_rate, steps,
                                         seed, "style-prosody-v1"))


class Classifier:
    """Batched audio labels: "task:label" names with probabilities.

    model: a trained Checkpoint (prosody-classifier: same audio.prosody features as in
    training), or a Model of backend vox or transformers-classification.
    """
    def __init__(self, model: Checkpoint | Model):
        if isinstance(model, dict):
            model = from_row(Checkpoint, model) if "model" in model else from_row(Model, model)
        self.spec = model.model if isinstance(model, Checkpoint) else model
        device = self.spec.config.get("device", "cpu")
        if self.spec.backend == "prosody-classifier":
            self.net, architecture = _load_classifier(self.spec)
            self.net.to(device).eval()
            self.labels = architecture["labels"]
        elif self.spec.backend == "vox":
            # Reuse the existing classifiers repository, installed into this environment.
            import torch
            from vox.labeling.neural import GroupModel
            self.net = GroupModel(Path(self.spec.location), torch.device(device))
        elif self.spec.backend == "transformers-classification":
            from transformers import pipeline
            self.net = pipeline("audio-classification", model=str(self.spec.location),
                                revision=self.spec.revision, device=device)
        else:
            raise ValueError(f"Unknown classifier backend: {self.spec.backend}")

    def __call__(self, audio: list[Audio]) -> list[Labels]:
        import soundfile as sf
        audio = [from_row(Audio, a) for a in audio]
        if self.spec.backend == "prosody-classifier":
            import torch
            device = next(self.net.parameters()).device
            x = torch.tensor([prosody(a).vector() for a in audio], device=device)
            with torch.inference_mode():
                outputs = {task: o.softmax(-1).cpu() for task, o in self.net(x).items()}
            return [Labels([f"{task}:{name}" for task, names in self.labels.items() for name in names],
                           [float(p) for task in self.labels for p in outputs[task][i]])
                    for i in range(len(audio))]
        waveforms = [sf.read(normalize(a, 16_000, 1).data, dtype="float32")[0] for a in audio]
        if self.spec.backend == "vox":
            probabilities, names = self.net.predict(waveforms), self.net.class_names
            return [Labels([f"{task}:{name}" for task in probabilities for name in names[task]],
                           [float(x) for task in probabilities for x in probabilities[task][i]])
                    for i in range(len(audio))]
        results = self.net([{"array": w, "sampling_rate": 16_000} for w in waveforms], top_k=None)
        return [Labels([r["label"] for r in result], [float(r["score"]) for r in result])
                for result in results]
