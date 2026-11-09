"""A shop's reviews and orders as one graph: every op shape, views, a @graph stage and a
trainer. The other sections of the tour reuse it.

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
from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass
from types import SimpleNamespace

import fieldgraph as fg

POSITIVE = {"great", "love", "loved", "good", "fast", "perfect", "nice"}
NEGATIVE = {"bad", "slow", "broken", "late", "poor", "awful"}


# ── plain functions: no fieldgraph imports needed in library code ──────────────────────


def clean(text: str) -> str:  # 1→1, unnamed: inlined into its readers
    return " ".join(text.lower().replace("!", ".").split())


def word_count(text: str) -> int:
    return len(text.split())


def price_band(price: float) -> str:
    return "budget" if price < 20 else "mid" if price < 100 else "premium"


def coupon(code: str) -> int:  # bad codes raise: rows in fg.errors
    if not code.startswith("SAVE"):
        raise ValueError(f"not a coupon: {code!r}")
    return int(code[4:])


def sentences(text: str) -> Iterator[dict]:  # 1→N: rows get _parent
    for s in text.split("."):
        if s.strip():
            yield {"text": s.strip(), "chars": len(s.strip())}


async def language(text: str, key: str) -> str:  # async: `concurrency` calls in flight
    assert key == "demo-key", "the secret is resolved on the worker"
    await asyncio.sleep(0)
    return "pl" if any(w in text for w in ("dobry", "super")) else "en"


def vocabulary(texts: Iterable[str]) -> dict:  # N→1: a Value
    words: dict[str, int] = {}
    for t in texts:
        for w in clean(t).replace(".", " ").split():
            words[w] = words.get(w, 0) + 1
    return {"positive": sorted(POSITIVE & words.keys()), "negative": sorted(NEGATIVE & words.keys())}


class Sentiment:  # loads once per worker process
    def __init__(self, lexicon: dict):  # init= may hold Values
        self.pos, self.neg = set(lexicon["positive"]), set(lexicon["negative"])

    def __call__(self, text: list[str]) -> list[float]:  # fg.Batch: a list of rows at once
        out = []
        for t in text:
            words = t.replace(".", " ").split()
            score = sum(w in self.pos for w in words) - sum(w in self.neg for w in words)
            out.append(score / max(1, len(words)))
        return out


def streaks(orders: Iterable[dict]) -> Iterator[dict]:  # N→M with by=: state per customer
    last: dict[str, int] = {}
    run: dict[str, int] = {}
    for o in orders:
        c = o["customer"]
        run[c] = run.get(c, 0) + 1 if last.get(c, -2) == o["day"] - 1 else 1
        last[c] = o["day"]
        yield {"id": o["id"], "customer": c, "streak": run[c]}


def collate(rows: Iterable[dict], size: int) -> Iterator[list]:  # N→M: grouping is your code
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


@dataclass
class Model:
    weights: list[float]
    steps: int


def fit(batches: Iterable[list], epochs: int) -> Generator[Metric | Checkpoint, None, Model]:
    w = [0.0, 0.0, 3.0]  # stars ≈ w0·words + w1·sentiment + w2
    step = 0
    for epoch in range(epochs):
        for batch in batches:  # each iter() is a new pass
            loss = 0.0
            for words, sentiment, stars in batch:
                err = w[0] * words / 10 + w[1] * sentiment + w[2] - stars
                w = [w[0] - 0.05 * err * words / 10, w[1] - 0.05 * err * sentiment, w[2] - 0.05 * err]
                loss += err * err
            yield Metric(epoch, step, loss / len(batch))
            step += 1
        yield Checkpoint(epoch, w)
    return Model(w, step)


def predict(words: int, sentiment: float, weights: list[float]) -> float:  # reads the trainer's return
    return round(weights[0] * words / 10 + weights[1] * sentiment + weights[2], 2)


# ── data ──────────────────────────────────────────────────────────────────────────────

CATEGORIES = ["books", "games", "garden", "kitchen"]
TEXTS = [  # (text, stars)
    ("Great book. Loved it!", 5),
    ("Slow delivery. Box was broken.", 1),
    ("Good value. Fast shipping.", 4),
    ("Bad manual. Poor support. Awful", 1),
    ("Perfect gift! Nice colours.", 5),
    ("Dobry produkt. Super", 4),
    ("Arrived late. Still good.", 3),
    ("Nice. Great. Love the design!", 5),
    ("Poor fit. Slow refund.", 2),
]
PRODUCTS = [
    {"id": f"p{i}", "title": f"item {i}", "category": CATEGORIES[i % 4], "price": 7.5 * i * i}
    for i in range(1, 9)
]
CUSTOMERS = [
    {"id": f"c{i}", "name": f"customer {i}", "country": ["PL", "DE", "US"][i % 3]} for i in range(12)
]
ORDERS = [
    {"id": f"o{i:03d}", "customer": f"c{(i * i) % 12}", "product": f"p{1 + i % 8}", "day": i // 2}
    | {"code": "SAVE10" if i % 7 else "FREE"}
    for i in range(60)
]
REVIEWS = [
    {"id": f"r{i:02d}", "product": f"p{1 + (i * 3) % 8}", "customer": f"c{i % 12}"}
    | {"text": TEXTS[i % len(TEXTS)][0], "stars": TEXTS[i % len(TEXTS)][1]}
    for i in range(40)
]


# ── the graph ─────────────────────────────────────────────────────────────────────────


@fg.graph  # graphs nest: an inner stage is fused with the stage that calls it
def batches(reviews, size):
    return fg.op(collate)(reviews, size=size)


@fg.graph  # a stage: several ops as one node
def prepare(reviews, size):
    return batches(reviews, size)


def build(p: fg.Project) -> SimpleNamespace:
    P = p.table("products", PRODUCTS)  # editable tables
    C = p.table("customers", CUSTOMERS)
    ORD = p.table("orders", ORDERS)
    R = p.table("reviews", REVIEWS)

    band = fg.op(price_band)
    P["band"] = band(P.price)
    ORD["discount"] = fg.op(coupon, retries=2)(ORD.code)
    streak = p.table("streaks", fg.op(streaks, by="customer")(ORD))

    cleaned = fg.op(clean)(R.text)
    R["words"] = fg.op(word_count)(cleaned)
    lang = fg.op(language, concurrency=8, timeout=10)
    R["language"] = lang(cleaned, key=fg.secret("SHOP_API_KEY"))
    vocab = fg.op(vocabulary)(R.text)
    parts = p.table("sentences", fg.op(sentences, key=None)(cleaned))
    # Per sentence: a column of `reviews` could not wait for a Value computed from `reviews`.
    sentiment = fg.op(
        Sentiment,
        init={"lexicon": vocab},
        batch=fg.Batch(max_items=16, max_cost=200, cost="chars", max_wait_ms=20),
    )
    parts["sentiment"] = sentiment(parts.text)
    mood = p.view(
        "mood", "SELECT _parent AS _id, avg(sentiment) AS sentiment FROM sentences GROUP BY _parent"
    )

    facts = p.view(
        "facts",
        """SELECT r._id, r.stars, r.words, m.sentiment, r.language, p.category, p.band, c.country
           FROM reviews r JOIN mood m ON m._id = r._id
           JOIN products p ON r.product = p._id JOIN customers c ON r.customer = c._id""",
    )
    by_category = p.view(
        "by_category",
        """SELECT category AS _id, count(*) AS reviews, avg(stars) AS stars, avg(sentiment) AS sentiment
           FROM facts GROUP BY category""",
    )
    best = p.view(
        "best",
        "SELECT _id, stars, sentiment FROM facts WHERE stars >= :min ORDER BY sentiment DESC",
        params={"min": 4},
    )
    errors = p.view("errors", "SELECT op AS _id, count(*) AS n FROM fg.errors GROUP BY op", store=False)

    trainer = fg.op(fit)
    run = trainer(prepare(facts, size=8), epochs=3)
    metrics = p.table("metrics", run.of(Metric))  # one yields table, one table per type
    checkpoints = p.table("checkpoints", run.of(Checkpoint))
    # Scoring reads the trainer's return; columns on `reviews` would feed back into training.
    scored = p.view("scored", "SELECT _id, words, sentiment, stars FROM facts")
    scored["predicted"] = fg.op(predict)(scored.words, scored.sentiment, weights=run.result.weights)

    p.worker("scorer", ops=[sentiment], cpu=1, memory="1GB", count=2, hosts="*")  # two processes
    p.worker("trainer", ops=[prepare, trainer])  # the stage runs fused with the trainer
    targets = [P.band, ORD.discount, streak, R.words, R.language, vocab, parts, mood, facts]
    targets += [by_category, best, run, metrics, checkpoints, scored]
    return SimpleNamespace(**locals())


def done(job: fg.Job) -> dict:
    """Rows computed and taken from the cache, per op that saw any."""
    return {r["op"]: (r["done"], r["cached"]) for r in job.progress().to_pylist() if r["done"] or r["cached"]}


def run(p: fg.Project, check) -> SimpleNamespace:
    g = build(p)
    j1 = p.run(*g.targets, name="shop").wait()
    assert j1.status == "partial", j1._error  # the bad coupons are failed rows
    first = done(j1)
    assert first["word_count"] == (40, 0), first

    cats = p.sql("SELECT _id, reviews FROM by_category ORDER BY _id").to_pylist()
    check("views: GROUP BY over a join of four inputs", [c["_id"] for c in cats] == CATEGORIES, cats)
    best = p.sql("SELECT stars, sentiment FROM best").to_pylist()
    check(
        "views: :min param, ORDER BY",
        all(r["stars"] >= 4 for r in best)
        and [r["sentiment"] for r in best] == sorted((r["sentiment"] for r in best), reverse=True),
    )
    check(
        "1→1 with retries: bad coupons in fg.errors",
        p.sql("SELECT n FROM errors WHERE _id = 'coupon'").to_pylist() == [{"n": 9}],
    )
    langs = p.sql("SELECT language, count(*) AS n FROM reviews GROUP BY 1 ORDER BY 1").to_pylist()
    check("async op with a secret", langs == [{"language": "en", "n": 36}, {"language": "pl", "n": 4}], langs)
    kids = p.sql("SELECT text FROM sentences WHERE _parent = 'r01' ORDER BY _pos").to_pylist()
    check("1→N: rows with _parent", [k["text"] for k in kids] == ["slow delivery", "box was broken"], kids)
    vocab = p.get(g.vocab)
    check("N→1: a Value", "great" in vocab["positive"] and "awful" in vocab["negative"], vocab)
    s = p.sql("SELECT DISTINCT sentiment FROM sentences WHERE text = 'great book'").to_pylist()
    check("class with init= Value, Batch(cost, max_cost)", s == [{"sentiment": 0.5}], s)
    longest = p.sql(
        "SELECT customer, max(streak) AS n FROM streaks GROUP BY 1 ORDER BY n DESC LIMIT 1"
    ).to_pylist()
    check("N→M with by=: one call per key", longest[0]["n"] >= 2, longest)
    epochs = p.sql("SELECT DISTINCT epoch FROM metrics ORDER BY epoch").to_pylist()
    check("@graph stage + N→M trainer, .of(type)", [e["epoch"] for e in epochs] == [0, 1, 2], epochs)
    model = p.get(g.run.result)
    check("generator .result", isinstance(model, Model) and model.steps == 15, model)
    pred = p.sql("SELECT predicted FROM scored WHERE _id = 'r00'").to_pylist()
    check("1→1 reading .result.weights", pred[0]["predicted"] == predict(4, 0.5, model.weights), pred)

    j2 = p.run(*g.targets).wait()
    again = done(j2)
    stored = {op: n for op, n in again.items() if op not in ("clean", "collate")}  # unnamed ops keep no cache
    check("rerun: every stored cell is a hit", all(d == 0 for d, _ in stored.values()), again)

    g.R.update("r01", text="Fast delivery. Box was perfect.")  # one review edited, one added
    g.R.append(
        [{"id": "r40", "product": "p2", "customer": "c3", "text": "Awful. Broken on arrival.", "stars": 1}]
    )
    j3 = p.run(*g.targets).wait()
    edit = done(j3)
    check("an edit and an append recompute only their rows", edit["language"] == (2, 39), edit)
    [before] = p.sql(f"SELECT sentiment FROM facts FOR VERSION AS OF '{j1.id}' WHERE _id = 'r01'").to_pylist()
    [after] = p.sql("SELECT sentiment FROM facts WHERE _id = 'r01'").to_pylist()
    check("FOR VERSION AS OF a job", before["sentiment"] < 0 < after["sentiment"], (before, after))
    g.jobs = [j1, j2, j3]
    sources(p, check)
    return g


def title_length(title: str) -> int:
    return len(title)


def sources(p: fg.Project, check) -> None:
    """One table of two shops' items: each source its own definition (design 3.3)."""
    catalog = p.table("catalog")
    catalog.sources["shop"] = p.table(
        "shop_items", [{"id": "p1", "title": "mug"}, {"id": "p2", "title": "bowl"}]
    )
    catalog.sources["partner"] = p.table("partner_items", [{"id": "p1", "title": "teapot"}])
    catalog["length"] = fg.op(title_length)(catalog.title)
    job = p.run(catalog).wait()
    got = p.sql("SELECT _id, _source, length FROM catalog ORDER BY _pos").to_pylist()
    want = [
        {"_id": "shop:p1", "_source": "shop", "length": 3},
        {"_id": "shop:p2", "_source": "shop", "length": 4},
        {"_id": "partner:p1", "_source": "partner", "length": 6},
    ]
    check("sources: one table of several, ids namespaced, a column over all", got == want, (job._error, got))
    del catalog.sources["partner"]
    left = p.sql("SELECT _source, count(*) AS n FROM catalog GROUP BY _source").to_pylist()
    check("del a source removes its rows", left == [{"_source": "shop", "n": 2}], left)
