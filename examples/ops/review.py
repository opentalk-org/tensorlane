"""Small text operations for the independent review graph."""

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

from ._types import PromptRow as Prompt
from ._types import WordList, WordRow


async def read_prompts(path: Path) -> AsyncIterator[Prompt]:
    text = await asyncio.to_thread(path.read_text, encoding="utf-8")
    for line in text.splitlines():
        row = json.loads(line)
        yield Prompt(id=row["id"], text=row["text"])


def distinct_words(text: str) -> Iterator[WordRow]:
    for word in sorted(set(text.casefold().split())):
        yield WordRow(word=word)


def shortlist(words: Iterator[WordRow], limit: int) -> WordList:
    return WordList(words=sorted(words, key=lambda row: row.word)[:limit])


def largest(values: list[int]) -> int:
    return max(values)


def scale(size: int, factor: int) -> int:
    return size * factor
