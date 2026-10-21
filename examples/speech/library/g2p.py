"""eSpeak labels, Transformers seq2seq G2P, CTC alignment reward, and policy gradients."""
import math
import re
import unicodedata
from functools import lru_cache
from typing import Callable
from .types import Audio, Checkpoint, Model, from_row
from .learning import fit, seed_all, value


def preprocess(text: str, language: str) -> str:
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"<[^>]+>", " ", text)
    return " ".join(text.split())


def espeak(text: str, language: str) -> list[str]:
    from phonemizer import phonemize as run
    from phonemizer.separator import Separator
    output = run(text, language={"en": "en-us"}.get(language, language), backend="espeak", strip=True,
                 preserve_punctuation=False, with_stress=False,
                 separator=Separator(phone=" ", word=" | ", syllable=""))
    return output.split()


def _load(checkpoint):
    from transformers import AutoTokenizer, AutoModelForSeq2SeqLM
    spec = from_row(Checkpoint, checkpoint).model
    if spec.backend != "transformers-g2p":
        raise ValueError("G2P requires a Transformers encoder-decoder checkpoint, e.g. ByT5")
    tokenizer = AutoTokenizer.from_pretrained(spec.location, revision=spec.revision)
    net = AutoModelForSeq2SeqLM.from_pretrained(spec.location, revision=spec.revision)
    return tokenizer, net


def train_supervised(examples, initial_checkpoint: Checkpoint,
                     learning_rate: float, steps: int, seed: int):
    """Supervised G2P on rows with text and phonemes; yields Metric/Checkpoint."""
    seed_all(seed)
    tokenizer, net = _load(initial_checkpoint)

    def loss(model, row):
        device = next(model.parameters()).device
        inputs = tokenizer(value(row, "text"), return_tensors="pt").to(device)
        labels = tokenizer(" ".join(value(row, "phonemes")), return_tensors="pt").input_ids.to(device)
        return model(**inputs, labels=labels).loss

    def save(path):
        net.save_pretrained(path)
        tokenizer.save_pretrained(path)

    return (yield from fit(net, examples, None, initial_checkpoint, learning_rate, steps, seed,
                           loss, save, "transformers-g2p", "g2p-cross-entropy-v1"))


@lru_cache(maxsize=2)
def _alignment_model(location, revision, device):
    from transformers import AutoProcessor, AutoModelForCTC
    processor = AutoProcessor.from_pretrained(location, revision=revision)
    net = AutoModelForCTC.from_pretrained(location, revision=revision).to(device).eval()
    return processor, net


def alignment_loss(audio: Audio, phonemes: list[str], model: Model) -> float:
    """CTC negative log-likelihood over possible alignments, normalized per phone.

    This scores alignment likelihood; it does not output hard alignment spans.
    Unknown/empty/impossible candidates receive a fixed penalty, never zero.
    """
    import torch
    import soundfile as sf
    from .audio import normalize
    audio = from_row(Audio, audio)
    if model.backend != "transformers-phoneme-ctc":
        raise ValueError("Alignment needs a phoneme CTC model, not a text CTC model")
    device = model.config.get("device", "cpu")
    processor, net = _alignment_model(str(model.location), model.revision, device)
    phones = [phone for phone in phonemes if phone != "|"]
    penalty = float(model.config.get("invalid_penalty", 100.0))
    if not phones:
        return penalty
    ids = processor.tokenizer.convert_tokens_to_ids(phones)
    if any(i is None or i in (processor.tokenizer.unk_token_id, net.config.pad_token_id) for i in ids):
        return penalty
    source = normalize(audio, processor.feature_extractor.sampling_rate, 1)
    waveform, sr = sf.read(source.data, dtype="float32")
    inputs = processor(waveform, sampling_rate=sr, return_tensors="pt").to(device)
    with torch.inference_mode():
        probabilities = net(**inputs).logits.log_softmax(-1).transpose(0, 1)
        targets = torch.tensor(ids, dtype=torch.long, device=device)
        loss = torch.nn.functional.ctc_loss(
            probabilities, targets, [probabilities.shape[0]], [len(ids)],
            blank=net.config.pad_token_id, reduction="sum", zero_infinity=False,
        ) / len(ids)
    result = float(loss.cpu())
    return result if math.isfinite(result) else penalty


class AlignmentReward:
    """RL reward from a forced aligner: lower alignment loss gives higher reward."""
    def __init__(self, model: Model):
        self.model = model

    def __call__(self, audio: Audio, phonemes: list[str]) -> float:
        return -alignment_loss(audio, phonemes, self.model)


def train_rl(examples, initial_checkpoint: Checkpoint, reward: Model | Callable,
             learning_rate: float, steps: int, seed: int):
    """REINFORCE with a greedy self-critical baseline. Rows: text, audio.

    reward: an aligner Model (loaded here as AlignmentReward) or any reward(audio, phonemes).
    Per example: sample candidate phonemes, score them against the audio, update. No
    result-quality claim: a reference optimizer, not a tuned RL recipe. Start RL from a
    supervised checkpoint with state=None; its optimizer state belongs to another objective.
    """
    import torch
    seed_all(seed)
    tokenizer, net = _load(initial_checkpoint)
    if isinstance(reward, dict):
        reward = from_row(Model, reward)
    score = AlignmentReward(reward) if isinstance(reward, Model) else reward
    cap = int(initial_checkpoint.model.config.get("max_new_tokens", 256))

    def loss(model, row):
        inner = getattr(model, "module", model)    # DDP wraps the net; generate is on the net
        inner.eval()  # Match sampling/scoring distributions; gradients still enabled.
        device = next(inner.parameters()).device
        inputs = tokenizer(value(row, "text"), return_tensors="pt").to(device)
        with torch.no_grad():
            sampled = inner.generate(**inputs, do_sample=True, top_k=0, top_p=1.,
                                     temperature=1., max_new_tokens=cap)
            greedy = inner.generate(**inputs, do_sample=False, max_new_tokens=cap)
        sampled_phones = tokenizer.decode(sampled[0], skip_special_tokens=True).split()
        greedy_phones = tokenizer.decode(greedy[0], skip_special_tokens=True).split()
        candidate_reward = float(score(audio=value(row, "audio"), phonemes=sampled_phones))
        baseline_reward = float(score(audio=value(row, "audio"), phonemes=greedy_phones))
        if not math.isfinite(candidate_reward) or not math.isfinite(baseline_reward):
            raise ValueError("Reward must be finite")
        targets = sampled[:, 1:]
        if targets.numel() == 0:
            raise ValueError("Model sampled an empty token sequence")
        logits = model(**inputs, decoder_input_ids=sampled[:, :-1]).logits
        logp = logits.log_softmax(-1).gather(-1, targets.unsqueeze(-1)).squeeze(-1)
        mask = targets.ne(tokenizer.pad_token_id)
        return -(candidate_reward-baseline_reward) * logp[mask].sum()

    def save(path):
        net.save_pretrained(path)
        tokenizer.save_pretrained(path)

    return (yield from fit(net, examples, None, initial_checkpoint, learning_rate, steps, seed,
                           loss, save, "transformers-g2p", "g2p-reinforce-v1"))


class Phonemizer:
    """Batched G2P inference with a trained checkpoint: one phoneme list per text."""
    def __init__(self, model: Checkpoint, language: str):
        model = from_row(Checkpoint, model)
        self.tokenizer, self.net = _load(model)
        self.net.to(model.model.config.get("device", "cpu")).eval()
        self.cap = model.model.config.get("max_new_tokens", 256)

    def __call__(self, text: list[str]) -> list[list[str]]:
        import torch
        inputs = self.tokenizer(list(text), return_tensors="pt", padding=True)
        inputs = inputs.to(next(self.net.parameters()).device)
        with torch.inference_mode():
            output = self.net.generate(**inputs, max_new_tokens=self.cap)
        return [self.tokenizer.decode(o, skip_special_tokens=True).split() for o in output]
