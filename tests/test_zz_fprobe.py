import pytest
from test_streams import Metric, loss_of, ok, table, total, trainer

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def test_probe(p):
    log = p.table("log", fg.op(trainer, resume="state")(2))
    ok(p.run(log))
    print("LOG", p.sql("SELECT * FROM log").to_arrow().schema)
    print("ROWS", p.sql("SELECT * FROM log ORDER BY _pos").to_pylist())
    m = log.of(Metric)
    print("OF", p.sql("SELECT * FROM fg.tables").to_pylist())
    m["double"] = fg.op(loss_of)({"step": m.step, "loss": m.loss})
    ok(p.run(m.double))
    print("GOT", p.get(m.double))


def test_probe2(p):
    t = table(p, 3)
    v = fg.op(total)(t.x)
    job = ok(p.run(v))
    print("JOB", p.sql("SELECT id, inputs FROM fg.jobs").to_pylist())
    print("VER", p.sql("SELECT * FROM fg.versions").to_pylist())
