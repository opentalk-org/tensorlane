"""Offline corpus indexing and executable arithmetic programming tasks."""
import ast
from collections import Counter
from collections.abc import Iterator
from math import log, sqrt
from operator import add, mul, sub
import re


def terms(text):
    return re.findall(r"\w+", text.lower())


def postings(doc: int, content: str) -> Iterator[tuple[str, int, int]]:
    for term, count in sorted(Counter(terms(content)).items()):
        yield term, doc, count


def edges(content: str) -> Iterator[tuple[str, str]]:
    for first, second in zip(terms(content), terms(content)[1:]):
        yield first, second


def nearest(query: str, pages: list[str]) -> str:
    """Rank by a fitted TF-IDF cosine index and extract a supporting sentence."""
    docs = [Counter(terms(page)) for page in pages]
    frequency = Counter(term for doc in docs for term in doc)
    weights = {word: 1 + log((1 + len(docs)) / (1 + n)) for word, n in frequency.items()}

    def vector(words):
        weighted = [words[term] * weight for term, weight in weights.items()]
        norm = sqrt(sum(x * x for x in weighted)) or 1.0
        return [v / norm for v in weighted]

    request = vector(Counter(terms(query)))
    scores = [sum(x * y for x, y in zip(request, vector(doc), strict=True)) for doc in docs]
    index = max(range(len(scores)), key=scores.__getitem__)
    if scores[index] == 0:
        return "No match"
    return pages[index]


def cluster(pages: Iterator[str]) -> list[int]:
    """Two-means in a count embedding. The document order is preserved."""
    rows = [Counter(terms(page)) for page in pages]
    if not rows:
        return []
    vocabulary = sorted(set().union(*rows))
    points = [[row[k] for k in vocabulary] for row in rows]
    centers = [points[0], points[-1]]
    for _ in range(10):
        labels = []
        for point in points:
            distance = [sum((x - y) ** 2 for x, y in zip(point, center, strict=True)) for center in centers]
            labels.append(distance.index(min(distance)))
        for k in (0, 1):
            members = [point for point, label in zip(points, labels, strict=True) if label == k]
            if members:
                centers[k] = [sum(axis) / len(members) for axis in zip(*members, strict=True)]
    return labels


def propose(m: int, b: int) -> str:
    return f"x * {m} + {b}"


def review(program: str, m: int, b: int) -> bool:
    """Independent verifier. Restrict candidates to a pure expression language."""
    tree = ast.parse(program, mode="eval")

    def evaluate(node, x):
        match node:
            case ast.Name(id="x"):
                return x
            case ast.Constant(value=int(n)):
                return n
            case ast.BinOp(left=a, op=op, right=c):
                operation = {ast.Add: add, ast.Mult: mul, ast.Sub: sub}[type(op)]
                return operation(evaluate(a, x), evaluate(c, x))
            case _:
                raise ValueError("outside candidate language")

    return all(evaluate(tree.body, x) == m * x + b for x in range(-5, 6))


def score(document: int, frequency: int) -> tuple[int, float]:
    return document, 1 + log(frequency)
