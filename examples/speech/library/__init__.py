"""Ordinary Python speech functions and classes, independent of fieldgraph.

Call them directly with dataclasses, lists, iterables and Paths; pipeline.py wraps the same
code with fg.op. Shapes follow docs/design.md 3.1: functions that return give one value per row,
generators yield rows, classes load a model once and take batches, trainers read streams
and yield metrics/checkpoints. Domain types live in types.py.

GPU backends need optional dependencies and weights; see ../INTEGRATIONS.txt.
"""
