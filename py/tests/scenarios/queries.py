"""Real SDK parameter binding and failure recovery."""

import pytest
import tensorlane as tl


def test_sql_stream_with_positional_and_named_parameters(repo):
    client = tl.open(repo, store=".tensorlane", branch="main")
    assert client.sql("select $1 + 1 as n", [4]) == [{"n": 5}]
    unsafe = "don't break'; drop table test; --"
    assert list(client.iter_sql("select :key as value", {"key": unsafe})) == [{"value": unsafe}]
    assert client.sql("select 1 as n where false") == []


def test_query_failure_is_observable_and_client_recovers(repo, monkeypatch):
    monkeypatch.chdir(repo)
    with pytest.raises(tl.TensorlaneError) as err:
        tl.sql("drop table t")
    assert err.value.status != 0
    assert "SELECT" in str(err.value)
    assert tl.sql("select 40+2 as answer") == [{"answer": 42}]
