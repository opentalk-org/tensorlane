import unittest
from dataclasses import dataclass, field

import pyarrow as pa

from fieldgraph.tables import codec


@dataclass
class Word:
    text: str
    confidence: float | None = None


@dataclass
class Score:
    words: list[Word] = field(default_factory=list)


class AnnotationTests(unittest.TestCase):
    def test_empty_nested_list_preserves_declared_element_type(self):
        empty, _ = codec.encode('score', [Score()], lambda path: 'unused')
        populated, _ = codec.encode('score', [Score([Word('hello', 0.9)])], lambda path: 'unused')
        self.assertEqual(empty, populated)
        self.assertEqual(empty.type.field('words').type.value_type.field('confidence').type, pa.float64())

    def test_empty_list_and_null_rows_preserve_declared_element_type(self):
        empty, _ = codec.encode('score', [None, Score()], lambda path: 'unused')
        populated, _ = codec.encode('score', [Score([Word('hello')])], lambda path: 'unused')
        self.assertEqual(empty, populated)
