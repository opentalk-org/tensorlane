"""Operations views: fg.edges, progress, diagrams and the status commands (MVP 5)."""

import pytest
from test_cache import column, table

pytestmark = pytest.mark.mvp(5)


def test_edges_count_what_reruns_and_appends_read(p, tmp_path):
    t = table(p, tmp_path / "calls.log")
    rerun = p.run(t).wait(10)
    assert set(column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{rerun.id}' AND op IS NOT NULL")) == {0}
    t.append([{"id": "3", "x": 3, "z": 0}, {"id": "4", "x": 4, "z": 0}])
    job = p.run(t.a).wait(10)
    assert column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{job.id}' AND op = 'first'") == [2]
