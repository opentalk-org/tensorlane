import asyncio
from collections.abc import AsyncIterator, Iterator

from ops._types import AsyncDoc, Finding


def make_docs(count: int) -> Iterator[AsyncDoc]:
    categories = ("legal", "med", "tech", "fin")
    for i in range(count):
        yield AsyncDoc(f"d{i:02d}", categories[i % 4], f"payload_document_{i:02d}")


async def enrich_doc(doc_id: str, text: str) -> tuple[int, str]:
    await asyncio.sleep(0.01)
    return len(text), f"v1:{doc_id}"


async def expand_findings(
    doc_id: str, category: str, score: int, tag: str
) -> AsyncIterator[Finding]:
    await asyncio.sleep(0.01)
    for idx in range(2):
        yield Finding(f"{doc_id}:f{idx}", doc_id, category, f"{tag}:f{idx}", score + idx)
