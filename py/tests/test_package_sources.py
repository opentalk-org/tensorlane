"""Package calls must execute in the repository that declared the import."""

import pytest

from test_invocations import dispatch_graph
from test_worker import leaf, open_worker, response, row_input, schema, send
from worker_graphs import RATES


def invoke(sock, file):
    op = leaf("adjust", {"pos:0": row_input()}, {"": schema(value="Int")})
    op["kind"]["Compute"]["call"]["file"] = file
    send(sock, op, {"pos:0": [3, 10]})
    return response(sock)


def package(root, factor):
    directory = root / "adjustments"
    directory.mkdir(parents=True)
    (directory / "__init__.py").write_text(f"FACTOR = {factor}\n")
    (directory / "rates.py").write_text(RATES)


def test_compiled_package_uses_dependency_code(tmp_path):
    package(tmp_path, 2)
    package(tmp_path / "@pricing", 5)
    with open_worker(tmp_path) as sock:
        dispatch_graph(sock, tmp_path, "package")
        result = response(sock)
        assert isinstance(result, tuple), result
        assert result[1].column("value").to_pylist() == [15, 50]
        assert response(sock) is None


@pytest.mark.parametrize("mount, expected", [("", [6, 20]), ("@pricing/", [15, 50])])
def test_package_uses_its_own_mount(tmp_path, mount, expected):
    package(tmp_path, 2)
    package(tmp_path / "@pricing", 5)
    with open_worker(tmp_path) as sock:
        for _ in range(2):
            result = invoke(sock, mount + "pkg:adjustments.rates")
            assert isinstance(result, tuple), result
            port, batch = result
            assert port == ""
            assert batch.column(0).to_pylist() == expected
            assert response(sock) is None


def test_unavailable_dependency_package_cannot_select_the_caller(tmp_path):
    package(tmp_path, 2)
    (tmp_path / "@pricing").mkdir()
    with open_worker(tmp_path) as sock:
        result = invoke(sock, "@pricing/pkg:adjustments.rates")
        if isinstance(result, tuple):
            assert response(sock) is None
        assert isinstance(result, str) and "ModuleNotFoundError" in result, result


def test_package_cannot_use_a_symlinked_mount(tmp_path):
    package(tmp_path, 2)
    (tmp_path / "@pricing").symlink_to(tmp_path, target_is_directory=True)
    with open_worker(tmp_path) as sock:
        result = invoke(sock, "@pricing/pkg:adjustments.rates")
        if isinstance(result, tuple):
            assert response(sock) is None
        assert isinstance(result, str) and "invalid dependency root" in result, result


def test_warm_worker_rejects_a_switch_between_package_roots(tmp_path):
    package(tmp_path / "@pricing", 5)
    package(tmp_path / "@other", 7)
    with open_worker(tmp_path) as sock:
        first = invoke(sock, "@pricing/pkg:adjustments.rates")
        assert isinstance(first, tuple), first
        assert first[1].column(0).to_pylist() == [15, 50]
        assert response(sock) is None
        result = invoke(sock, "@other/pkg:adjustments.rates")
        if isinstance(result, tuple):
            assert response(sock) is None
        assert isinstance(result, str) and "worker import root" in result, result
        last = invoke(sock, "@pricing/pkg:adjustments.rates")
        assert isinstance(last, tuple), last
        assert last[1].column(0).to_pylist() == [15, 50]
        assert response(sock) is None


@pytest.mark.parametrize("linked", ["directory", "__init__.py", "rates.py"])
def test_worker_rejects_linked_package_code_before_import(tmp_path, linked):
    package(tmp_path, 2)
    child = tmp_path / "@pricing"
    child.mkdir()
    target = tmp_path / "adjustments"
    if linked == "directory":
        (child / "adjustments").symlink_to(target, target_is_directory=True)
    else:
        package(child, 5)
        path = child / "adjustments" / linked
        path.unlink()
        path.symlink_to(target / linked)
    (target / "__init__.py").write_text(
        "from pathlib import Path\nPath('outside-ran').touch()\nFACTOR = 2\n"
    )
    with open_worker(tmp_path) as sock:
        result = invoke(sock, "@pricing/pkg:adjustments.rates")
        if isinstance(result, tuple):
            assert response(sock) is None
        assert not (tmp_path / "outside-ran").exists(), "caller initializer executed"
        assert isinstance(result, str) and "linked package" in result, result
