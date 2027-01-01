import hashlib
import math
import random
import re
from collections.abc import Iterator

from ops._types import (
    AccuracyEval,
    CalibrationEval,
    Features,
    Sample,
    TextVector,
    ValSplitRow,
)

CATEGORIES = ("billing", "technical", "shipping", "returns", "account", "promo")
LABELS = ("neg", "neu", "pos")
VOCAB = (
    "refund",
    "broken",
    "fast",
    "delivery",
    "great",
    "service",
    "broken",
    "delay",
    "invoice",
    "crash",
    "helpful",
    "agent",
    "cancel",
    "upgrade",
    "slow",
    "awesome",
    "missing",
    "package",
    "charged",
    "twice",
    "resolved",
    "quickly",
    "bug",
    "error",
    "smooth",
    "checkout",
    "terrible",
    "wait",
    "excellent",
    "support",
    "discount",
    "code",
)


def clean_text_v1(raw_text: str) -> str:
    """Text cleaning v1: lowercase and strip punctuation."""
    s = raw_text.lower().strip()
    return re.sub(r"[^a-z0-9\s]+", " ", s)


def clean_text_v2(raw_text: str) -> str:
    """Text cleaning v2: lowercase, collapse whitespace, drop 1-char tokens."""
    s = re.sub(r"[^a-z0-9\s]+", " ", raw_text.lower())
    tokens = [tok for tok in s.split() if len(tok) > 1]
    return " ".join(tokens)


def impute_and_clip_v1(num_a: float, num_b: float) -> float:
    """Numeric feature transform v1: clipped ratio with log damping."""
    a = 0.0 if num_a is None else max(min(float(num_a), 100.0), -100.0)
    b = (
        1.0
        if (num_b is None or abs(float(num_b)) < 1e-6)
        else max(min(float(num_b), 100.0), -100.0)
    )
    return round(math.asinh(a / b), 6)


def impute_and_clip_v2(num_a: float, num_b: float) -> float:
    """Numeric feature transform v2: z-clipped interaction + log1p magnitude."""
    a = 0.0 if num_a is None else max(min(float(num_a), 50.0), -50.0)
    b = 1.0 if num_b is None else max(min(float(num_b), 50.0), -50.0)
    return round(math.tanh((a - 0.5 * b) / 15.0) + 0.1 * math.log1p(abs(a * b)), 6)


class HashingVectorizerOp:
    """Class-init hashing n-gram vectorizer loaded once per worker process."""

    def __init__(self, n_features: int = 48, ngram_max: int = 2) -> None:
        if n_features < 1 or ngram_max not in (1, 2):
            raise ValueError("use a positive dimension and unigrams or bigrams")
        self.n_features = n_features
        self.ngram_max = ngram_max

    def __call__(self, clean_text: str) -> TextVector:
        vec = [0.0] * self.n_features
        toks = clean_text.split()
        ngrams = list(toks)
        if self.ngram_max >= 2:
            ngrams.extend(f"{toks[i]}_{toks[i + 1]}" for i in range(len(toks) - 1))
        for g in ngrams:
            h = int.from_bytes(hashlib.blake2b(g.encode("utf-8"), digest_size=4).digest(), "little")
            idx = h % self.n_features
            sign = 1.0 if (h & 1) == 0 else -1.0
            vec[idx] += sign
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return TextVector([round(v / norm, 5) for v in vec])


def combine_features_v1(text_vec: list[float], num_feat: float, category: str) -> Features:
    """Feature fusion v1: concat hashed text vector, numeric feature, and category hash."""
    cat_idx = CATEGORIES.index(category)
    one_hot = [1.0 if i == cat_idx else 0.0 for i in range(len(CATEGORIES))]
    return Features(text_vec + [num_feat] + one_hot)


def combine_features_v2(text_vec: list[float], num_feat: float, category: str) -> Features:
    """Feature fusion v2: L2-reweighted text vector + squared numeric interaction + category."""
    cat_idx = CATEGORIES.index(category)
    one_hot = [0.5 if i == cat_idx else 0.0 for i in range(len(CATEGORIES))]
    scaled_text = [round(v * 1.15, 5) for v in text_vec]
    return Features(scaled_text + [num_feat, round(num_feat**2, 6)] + one_hot)


def batch_encode_labels(labels: list[str]) -> list[int]:
    """Batched label encoder mapping string labels to integer class ids."""
    mapping = {"neg": 0, "neu": 1, "pos": 2}
    return [mapping[lbl] for lbl in labels]


def score_linear_model(feature_vec: list[float]) -> float:
    """Deterministic linear classifier probability score over fused features."""
    dot = 0.0
    for i, v in enumerate(feature_vec):
        w = math.sin((i + 1) * 0.73) * 0.45
        dot += w * float(v)
    return round(1.0 / (1.0 + math.exp(-max(min(dot, 20.0), -20.0))), 6)


def pred_class(pred_prob: float) -> int:
    """Convert predicted probability into 3-class prediction."""
    if pred_prob < 0.38:
        return 0
    if pred_prob > 0.62:
        return 2
    return 1


def eval_accuracy(rows: Iterator[ValSplitRow]) -> AccuracyEval:
    total = correct = 0
    counts = [0, 0, 0]
    for row in rows:
        total += 1
        correct += row.label_id == row.pred_label
        counts[row.pred_label] += 1
    return AccuracyEval(total, round(correct / max(total, 1), 4), counts)


def eval_calibration(rows: Iterator[ValSplitRow]) -> CalibrationEval:
    n = 0
    brier = logloss = 0.0
    for row in rows:
        target = float(row.label_id == 2)
        prob = max(min(row.pred_prob, 1.0 - 1e-6), 1e-6)
        brier += (prob - target) ** 2
        logloss -= target * math.log(prob) + (1 - target) * math.log(1 - prob)
        n += 1
    return CalibrationEval(n, round(brier / max(n, 1), 5), round(logloss / max(n, 1), 5))


def tmp_word_count(clean_text: str) -> int:
    """Single-use throwaway WIP column: token count."""
    return len(clean_text.split())


def tmp_num_ratio(num_a: float, num_b: float) -> float:
    """Single-use throwaway WIP column: raw difference."""
    return round(float(num_a) - float(num_b), 4)


def make_samples(n: int, start_idx: int) -> Iterator[Sample]:
    rng = random.Random(777 + start_idx)
    for i in range(start_idx, start_idx + n):
        words = rng.choices(VOCAB, k=rng.randint(8, 22))
        punct = rng.choice(["!", "?!", "...", ".", ""])
        yield Sample(
            f"ex_{i:04d}",
            f"Ticket #{i}: " + " ".join(words) + punct,
            round(rng.gauss(10, 18), 3),
            round(rng.uniform(0.5, 25), 3),
            CATEGORIES[i % len(CATEGORIES)],
            LABELS[i % len(LABELS)],
            i % 10,
        )
