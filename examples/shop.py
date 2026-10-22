"""A shop's reviews and orders as one graph (docs/design.md). Runs in test mode in seconds:
`python examples/shop.py`. Nothing here is compute heavy; the graph is the point.

    products ──── band ─────────────────────────────┐
    customers ──────────────────────────────────────┤
    reviews ──┬── words, language ──────────────────┼──> facts ──┬──> by_category (GROUP BY)
              ├── sentences ── sentiment ── mood ───┘    (join)  ├──> best (ORDER BY, :min)
              └── vocabulary ──────┘ (init=)                     ├──> prepare ──> fit ──┬──> metrics
                                                                 │    (@graph)          ├──> checkpoints
                                                                 └──> scored ── predicted <─┘ (.result)
    orders ───┬── discount (bad codes land in fg.errors)
              └── streaks (by=customer)
"""
import asyncio
import os
from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass

import fieldgraph as fg

POSITIVE = {"great", "love", "loved", "good", "fast", "perfect", "nice"}
NEGATIVE = {"bad", "slow", "broken", "late", "poor", "awful"}


# ── plain functions: no fieldgraph imports needed in library code ──────────────────────

def clean(text: str) -> str:                               # 1→1, store=False: inlined
    return " ".join(text.lower().replace("!", ".").split())


def word_count(text: str) -> int:
    return len(text.split())


def price_band(price: float) -> str:
    return "budget" if price < 20 else "mid" if price < 100 else "premium"


def coupon(code: str) -> int:                              # bad codes raise: rows in fg.errors
    if not code.startswith("SAVE"):
        raise ValueError(f"not a coupon: {code!r}")
    return int(code[4:])


def sentences(text: str) -> Iterator[dict]:                # 1→N: rows get _parent
    for s in text.split("."):
        if s.strip():
            yield {"text": s.strip(), "chars": len(s.strip())}


async def language(text: str, key: str) -> str:            # async: `concurrency` calls in flight
    assert key, "the secret is resolved on the worker"
    await asyncio.sleep(0)
    return "pl" if any(w in text for w in ("dobry", "super")) else "en"


def vocabulary(texts: Iterable[str]) -> dict:              # N→1: a Value
    words: dict[str, int] = {}
    for t in texts:
        for w in clean(t).replace(".", " ").split():
            words[w] = words.get(w, 0) + 1
    return {"positive": sorted(POSITIVE & words.keys()), "negative": sorted(NEGATIVE & words.keys())}


class Sentiment:                                           # loads once per worker process
    def __init__(self, lexicon: dict):                     # init= may hold Values
        self.pos, self.neg = set(lexicon["positive"]), set(lexicon["negative"])

    def __call__(self, text: list[str]) -> list[float]:    # fg.Batch: a list of rows at once
        out = []
        for t in text:
            words = t.replace(".", " ").split()
            score = sum(w in self.pos for w in words) - sum(w in self.neg for w in words)
            out.append(score / max(1, len(words)))
        return out


def streaks(orders: Iterable[dict]) -> Iterator[dict]:     # N→M with by=: one customer per process
    last: dict[str, int] = {}
    run: dict[str, int] = {}
    for o in orders:
        c = o["customer"]
        run[c] = run.get(c, 0) + 1 if last.get(c, -2) == o["day"] - 1 else 1
        last[c] = o["day"]
        yield {"id": o["id"], "customer": c, "streak": run[c]}


def collate(rows: Iterable[dict], size: int) -> Iterator[list]:   # N→M: grouping is your code
    batch = []
    for r in rows:
        batch.append((r["words"], r["sentiment"], r["stars"]))
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


@dataclass
class Metric:
    epoch: int
    step: int
    loss: float


@dataclass
class Checkpoint:
    epoch: int
    weights: list[float]


def fit(batches: Iterable[list], epochs: int) -> Generator[Metric | Checkpoint, None, dict]:
    w = [0.0, 0.0, 3.0]                                     # stars ≈ w0·words + w1·sentiment + w2
    step = 0
    for epoch in range(epochs):
        for batch in batches:                              # each iter() is a new pass
            loss = 0.0
            for words, sentiment, stars in batch:
                err = w[0] * words / 10 + w[1] * sentiment + w[2] - stars
                w = [w[0] - 0.05 * err * words / 10, w[1] - 0.05 * err * sentiment, w[2] - 0.05 * err]
                loss += err * err
            yield Metric(epoch, step, loss / len(batch))
            step += 1
        yield Checkpoint(epoch, w)
    return {"weights": w, "steps": step}


def predict(words: int, sentiment: float, model: dict) -> float:   # reads the trainer's return
    w = model["weights"]
    return round(w[0] * words / 10 + w[1] * sentiment + w[2], 2)


# ── data ──────────────────────────────────────────────────────────────────────────────

CATEGORIES = ["books", "games", "garden", "kitchen"]
TEXTS = [  # (text, stars)
    ("Great book. Loved it!", 5), ("Slow delivery. Box was broken.", 1), ("Good value. Fast shipping.", 4),
    ("Bad manual. Poor support. Awful", 1), ("Perfect gift! Nice colours.", 5), ("Dobry produkt. Super", 4),
    ("Arrived late. Still good.", 3), ("Nice. Great. Love the design!", 5), ("Poor fit. Slow refund.", 2),
]
products = [{"id": f"p{i}", "title": f"item {i}", "category": CATEGORIES[i % 4], "price": 7.5 * i * i}
            for i in range(1, 9)]
customers = [{"id": f"c{i}", "name": f"customer {i}", "country": ["PL", "DE", "US"][i % 3]}
             for i in range(12)]
orders = [{"id": f"o{i:03d}", "customer": f"c{(i * i) % 12}", "product": f"p{1 + i % 8}", "day": i // 2,
           "code": "SAVE10" if i % 7 else "FREE"} for i in range(60)]
reviews = [{"id": f"r{i:02d}", "product": f"p{1 + (i * 3) % 8}", "customer": f"c{i % 12}",
            "text": TEXTS[i % len(TEXTS)][0], "stars": TEXTS[i % len(TEXTS)][1]} for i in range(40)]

# ── the graph ─────────────────────────────────────────────────────────────────────────

os.environ.setdefault("SHOP_API_KEY", "demo")               # or `fg secret set SHOP_API_KEY`
p = fg.project("shop")

P = p.table("products", products)                          # editable tables
C = p.table("customers", customers)
ORD = p.table("orders", orders)
R = p.table("reviews", reviews)

P["band"] = fg.op(price_band)(P.price)
ORD["discount"] = fg.op(coupon, retries=1)(ORD.code)
streak = p.table("streaks", fg.op(streaks, by="customer")(ORD))

cleaned = fg.op(clean, store=False)(R.text)
R["words"] = fg.op(word_count)(cleaned)
R["language"] = fg.op(language, concurrency=8)(cleaned, key=fg.secret("SHOP_API_KEY"))
vocab = fg.op(vocabulary)(R.text)
parts = p.table("sentences", fg.op(sentences, key=None)(cleaned))
# Per sentence: a column of `reviews` could not wait for a Value computed from `reviews`.
parts["sentiment"] = fg.op(Sentiment, init={"lexicon": vocab}, batch=fg.Batch(max_items=16))(parts.text)
mood = p.view("mood", "SELECT _parent AS _id, avg(sentiment) AS sentiment FROM sentences GROUP BY _parent")

facts = p.view("facts", """
    SELECT r._id, r.stars, r.words, m.sentiment, r.language, p.category, p.band, c.country
    FROM reviews r JOIN mood m ON m._id = r._id
    JOIN products p ON r.product = p._id JOIN customers c ON r.customer = c._id""")
by_category = p.view("by_category", """
    SELECT category AS _id, count(*) AS reviews, avg(stars) AS stars, avg(sentiment) AS sentiment
    FROM facts GROUP BY category""")
best = p.view("best", "SELECT _id, stars, sentiment FROM facts WHERE stars >= :min ORDER BY sentiment DESC",
              params={"min": 4})
long_parts = p.view("long_sentences", """
    SELECT s._id, s.text, s.chars, r.stars FROM sentences s JOIN reviews r ON s._parent = r._id
    WHERE s.chars > 10""")
errors = p.view("errors", "SELECT op AS _id, count(*) AS n FROM fg.errors GROUP BY op", store=False)


@fg.graph                                                  # a stage: several ops as one node
def prepare(reviews, size):
    return fg.op(collate, store=False)(reviews, size=size)


run = fg.op(fit)(prepare(facts, size=8), epochs=3)
metrics = p.table("metrics", run.of(Metric))               # one yields table, one table per type
checkpoints = p.table("checkpoints", run.of(Checkpoint))
# Scoring reads the trainer's return; columns on `reviews` would feed back into training.
scored = p.view("scored", "SELECT _id, words, sentiment, stars FROM facts")
scored["predicted"] = fg.op(predict)(scored.words, scored.sentiment, model=run.result)

everything = [P.band, ORD.discount, streak, R.words, R.language, vocab, parts, parts.sentiment, mood, facts,
              by_category, best, long_parts, run, metrics, checkpoints, scored, scored.predicted]


def show(title, sql):
    print(f"\n── {title}\n{p.sql(sql).to_pandas().to_string(index=False)}")


def done(job):
    return {r["op"]: (r["done"], r["cached"]) for r in job.progress().to_pylist() if r["done"] or r["cached"]}


j1 = p.run(*everything).wait()
assert j1.status == "succeeded", j1._error
print("first run:", done(j1))
show("categories", "SELECT * FROM by_category ORDER BY _id")
show("best reviews", "SELECT * FROM best LIMIT 5")
show("training", "SELECT epoch, min(loss) AS loss FROM metrics GROUP BY epoch ORDER BY epoch")
show("streaks", "SELECT customer, max(streak) AS longest FROM streaks GROUP BY customer ORDER BY longest DESC LIMIT 3")
show("predictions", "SELECT _id, stars, predicted FROM scored ORDER BY _id LIMIT 5")
show("errors (bad coupons)", "SELECT * FROM errors")
show("children of r01", "SELECT text, chars FROM sentences WHERE _parent = 'r01' ORDER BY _pos")
print("\nmodel:", p.get(run.result))

j2 = p.run(*everything).wait()                             # nothing changed: every cell is a hit
print("\nrerun:", j2.status, done(j2))

R.update("r01", text="Fast delivery. Box was perfect.")    # one review edited, one added
R.append([{"id": "r40", "product": "p2", "customer": "c3", "text": "Awful. Broken on arrival.", "stars": 1}])
j3 = p.run(*everything).wait()
print("after an edit:", j3.status, done(j3))
show("r01 before and after", f"""
    SELECT 'before' AS v, words, sentiment FROM facts FOR VERSION AS OF '{j1.id}' WHERE _id = 'r01'
    UNION ALL SELECT 'after', words, sentiment FROM facts WHERE _id = 'r01'""")
show("history", "SELECT id, status, cardinality(targets) AS targets FROM fg.jobs ORDER BY submitted")
