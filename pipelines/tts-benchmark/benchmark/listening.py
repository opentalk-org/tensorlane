"""Chronological two-player Elo with stable tie-breaking for unordered inputs."""

from ops._types import Rating


def elo(
    sequence: list[int],
    vote_id: list[str],
    a: list[str],
    b: list[str],
    choice: list[str],
    k: float = 24.0,
    initial: float = 1500.0,
) -> list[Rating]:
    ratings = {}
    if len(set(vote_id)) != len(vote_id) or k <= 0:
        raise ValueError("unique ballot IDs and a positive K are required")
    for _, _, left, right, result in sorted(zip(sequence, vote_id, a, b, choice, strict=True)):
        if left == right or result not in ("a", "b", "tie"):
            raise ValueError("invalid match")
        x = ratings.setdefault(left, Rating(left, initial, 0, 0, 0))
        y = ratings.setdefault(right, Rating(right, initial, 0, 0, 0))
        score = {"a": 1.0, "b": 0.0, "tie": 0.5}[result]
        expected = 1.0 / (1.0 + 10 ** ((y.rating - x.rating) / 400.0))
        change = k * (score - expected)
        x.rating += change
        y.rating -= change
        x.games += 1
        y.games += 1
        x.wins += int(result == "a")
        y.wins += int(result == "b")
        x.draws += int(result == "tie")
        y.draws += int(result == "tie")
    return [ratings[name] for name in sorted(ratings)]
