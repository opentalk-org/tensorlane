"""Minimal fieldgraph example (docs/design.md). Runs in test mode: `python examples/minimal.py`
(the sentiment model needs `transformers`).

Shapes come from signatures: return = 1→1, yield = 1→N, Iterable param = stream in.
"""
from dataclasses import dataclass
from typing import Generator, Iterable, Iterator

import fieldgraph as fg


# Plain Python: no fieldgraph imports needed in library code.
def word_count(text: str) -> int:                          # 1→1: a column
    return len(text.split())


def sentences(text: str) -> Iterator[dict]:                # 1→N: new rows
    for i, s in enumerate(text.split(".")):
        if s.strip():
            yield {"id": i, "text": s.strip()}


class Sentiment:                                           # model loads once per worker process
    def __init__(self, model: str):
        from transformers import pipeline
        self.pipe = pipeline("sentiment-analysis", model=model)

    def __call__(self, text: list[str]) -> list[float]:    # dynamic batch of rows
        return [r["score"] for r in self.pipe(text)]


def collate(rows: Iterable[dict]) -> Iterator[list]:      # N→M: grouping is your own code
    batch = []
    for row in rows:
        batch.append([row["words"], row["score"]])
        if len(batch) == 32:
            yield batch
            batch = []
    if batch:
        yield batch


@dataclass
class Metric:
    step: int
    loss: float


def train(batches: Iterable[list], steps: int) -> Generator[Metric, None, dict]:
    # stream in; yields metrics (no id field: _id = call + index), returns a summary
    for step, batch in zip(range(steps), batches):
        yield Metric(step, loss=1 / (1 + step + len(batch)))
    return {"steps": steps}


p = fg.project("demo")                                     # local: everything over shared memory

split = fg.op(sentences, key=None)                         # _id = parent id + index
count = fg.op(word_count)
sentiment = fg.op(Sentiment, init=dict(model="distilbert-base-uncased-finetuned-sst-2-english"),
                  batch=fg.Batch(max_items=64))
to_batches = fg.op(collate)                               # unnamed, so not stored: runs inside the trainer's read
trainer = fg.op(train)


@fg.graph                                                  # a stage: several ops as one node
def prepare(docs):
    parts = p.table("sentences", split(docs.text))         # tables created inside are fine
    parts["words"] = count(parts.text)
    parts["score"] = sentiment(parts.text)
    return to_batches(parts)


p.worker("gpu", ops=[sentiment], gpu=1)                    # other ops run on the default CPU worker

docs = p.table("docs", [{"id": "a", "text": "Good movie. Loved it."},
                        {"id": "b", "text": "Terrible, long, boring movie."}])
batches = prepare(docs)
run = trainer(batches, steps=100)
p.table("metrics", run.of(Metric))                         # Metric fields become columns

job = p.run(batches, run)       # runs both stages; training starts as soon as batches stream out
for line in job.logs(follow=True):                         # worker stdout/stderr
    print(line)
print(p.sql("SELECT _id, text, words, score FROM sentences").to_pandas())
print(p.sql("SELECT step, loss FROM metrics ORDER BY step").to_pandas())
print(p.get(run.result))                                   # explicit: bring the return value here

# p.run(batches, run) again: all hits, nothing runs (keys are known before the run).
# Change the sentiment model, then p.run(batches, run): only `score` recomputes, and the
#   trainer retrains because its input changed.
# p.run(run) alone: collate (unnamed, not stored) runs inside the trainer's read, and as a step
#   of prepare it runs the steps of prepare it reads: hits, unless `docs` or their code changed.
