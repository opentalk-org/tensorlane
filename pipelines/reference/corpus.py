"""Process a bounded web snapshot. No live network, credentials or APIs required."""
from collections import Counter, deque
from collections.abc import Iterator
from html.parser import HTMLParser
from io import BytesIO
from struct import pack
import wave


class Page(HTMLParser):
    def __init__(self, source):
        super().__init__()
        self.links = []
        self.text = []
        self.feed(source)
        self.close()

    def handle_starttag(self, tag, attrs):
        if tag == "a" and (link := dict(attrs).get("href")):
            self.links.append(link)

    def handle_data(self, data):
        if data.strip():
            self.text.append(data.strip())


def crawl(urls: list[str], bodies: list[str], seed: str) -> Iterator[tuple[str, str]]:
    snapshot = dict(zip(urls, bodies, strict=True))
    frontier = deque([seed])
    seen = {seed}
    while frontier:
        key = frontier.popleft()
        body = snapshot[key]
        yield key, body
        for link in Page(body).links:
            if link in snapshot and link not in seen:
                seen.add(link)
                frontier.append(link)


def extract(html: str) -> str:
    return " ".join(Page(html).text)


def normalize(text: str) -> str:
    return " ".join(text.lower().split())


def consensus(labels: list[str]) -> str:
    counts = Counter(labels)
    winner, votes = counts.most_common(1)[0]
    return winner if votes * 2 > len(labels) else "review"


def paired(text: str) -> tuple[str, bytes]:
    """Generate an aligned Morse-like pulse track for a text sample."""
    output = BytesIO()
    with wave.open(output, "wb") as track:
        track.setparams((1, 2, 8000, 0, "NONE", ""))
        for byte in text.encode():
            for bit in range(8):
                volume = 4096 if byte & (1 << bit) else 0
                track.writeframesraw(pack("<hh", volume, -volume) * 32)
    return text, output.getvalue()


def apply_changes(op: list[str], data: list[str]) -> Iterator[str]:
    value = None
    for action, text in zip(op, data, strict=True):
        if action == "delete":
            value = None
        elif action == "upsert":
            value = text
        else:
            raise ValueError("unrecognized update")
    if value is not None:
        yield value
