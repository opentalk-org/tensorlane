"""Small two-token language policy. Objectives and updates run on CPU."""
from collections.abc import Iterator
from math import exp, log, sqrt
from random import Random


def probability(logit):
    return 1 / (1 + exp(-max(-40, min(logit, 40))))


def context(prompt):
    return prompt.count("hot") - prompt.count("cold")


def train(prompts: list[str], outputs: list[int], rate: float) -> float:
    weight = 0.0
    for _ in range(10):
        for prompt, y in zip(prompts, outputs, strict=True):
            x = context(prompt)
            weight += rate * (y - probability(x * weight)) * x
    return weight


def dpo(reference: float, prompts: list[str], preferred: list[int]) -> float:
    # For binary actions, chosen minus rejected log probability is the
    # signed logit. Subtract the same log ratio under the frozen reference.
    beta = 0.5
    policy = reference
    for text, action in zip(prompts, preferred, strict=True):
        difference = (2 * action - 1) * context(text)
        delta = beta * (policy - reference) * difference
        policy += 0.1 * beta * probability(-delta) * difference
    return policy


def grpo(reference: float, prompts: list[str], targets: list[int], seed: int) -> float:
    policy = reference
    rng = Random(seed)
    for prompt, target in zip(prompts, targets, strict=True):
        x = context(prompt)
        old = probability(x * policy)
        actions = [int(rng.random() < old) for _ in range(16)]
        rewards = [int(action == target) for action in actions]
        mean = sum(rewards) / len(rewards)
        sigma = sqrt(mean * (1 - mean))
        if not sigma:
            continue
        for _ in range(3):
            p = probability(x * policy)
            gradient = 0.0
            for action, reward in zip(actions, rewards, strict=True):
                advantage = (reward - mean) / sigma
                ratio = p / old if action else (1 - p) / (1 - old)
                if (advantage > 0 and ratio < 1.2) or (advantage < 0 and ratio > 0.8):
                    gradient += advantage * ratio * (action - p) * x
            policy += 0.1 * gradient / len(actions)
    return policy


def distill(teacher: float, prompts: list[str]) -> float:
    weight = 0.0
    for _ in range(8):
        for text in prompts:
            x = context(text)
            target = probability(x * teacher / 2)
            weight += 0.25 * x * (target - probability(x * weight / 2))
    return weight


def acquire(policy: float, candidates: list[str]) -> str:
    return min(candidates, key=lambda x: abs(probability(context(x) * policy) - 0.5))


def generate(policy: float, prompts: list[str], seed: int) -> Iterator[tuple[str, int]]:
    rng = Random(seed)
    for text in prompts:
        yield text, int(rng.random() < probability(context(text) * policy))


def evaluate(policy: float, prompts: list[str], targets: list[int]) -> float:
    scores = []
    for text, y in zip(prompts, targets, strict=True):
        p = probability(context(text) * policy)
        scores.append(-log(max(1e-12, p if y else 1 - p)))
    return sum(scores) / len(scores)


def merge(weights: Iterator[float]) -> float:
    weights = list(weights)
    return sum(weights) / len(weights)


def online(prompts: Iterator[str], labels: Iterator[int]) -> Iterator[float]:
    state = 0.0
    for text, token in zip(prompts, labels, strict=True):
        x = context(text)
        state += 0.2 * (token - probability(x * state)) * x
        yield state


def multimodal(text: list[str], pixels: list[int], output: list[int]) -> tuple[float, float]:
    language, vision = 0.0, 0.0
    for _ in range(8):
        for prompt, pixel, y in zip(text, pixels, output, strict=True):
            x = context(prompt)
            v = pixel / 127.5 - 1
            residual = y - probability(language * x + vision * v)
            language += 0.1 * residual * x
            vision += 0.1 * residual * v
    return language, vision


def complete(prompt: str, weight: float) -> str:
    token = "warm" if probability(context(prompt) * weight) >= 0.5 else "cool"
    return f"{prompt} {token}"
