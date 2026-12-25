"""Loops inside loops are not supported."""
from sdk_retry import invoke


def refuse_nested_loops(repo, source, leaf):
    """The check refuses this program, so nothing of it can run."""
    (repo / "leaf.py").write_text(leaf)
    (repo / "flow.tlane").write_text(source)
    result = invoke(repo, "check", status=1)
    assert "contains another loop" in str(result), result
