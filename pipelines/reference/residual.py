"""Scalar operations in a deep residual feature graph."""
from math import tanh


def affine(x: float, gain: float, bias: float) -> float:
    return x * gain + bias


def activate(x: float) -> float:
    return tanh(x)


def combine(a: float, b: float) -> float:
    return (a + b) * 0.5
