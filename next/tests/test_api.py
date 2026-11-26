"""The built package exposes exactly the frozen API (docs/api/fieldgraph.pyi)."""

import ast
import importlib
import inspect
import pathlib

import fieldgraph as fg

_STUB_LOCAL = pathlib.Path(__file__).resolve().parents[1] / "docs" / "api" / "fieldgraph.pyi"
STUB = _STUB_LOCAL if _STUB_LOCAL.exists() else pathlib.Path(__file__).resolve().parents[2] / "docs" / "api" / "fieldgraph.pyi"


def stub_surface():
    tree = ast.parse(STUB.read_text())
    funcs, classes = {}, {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            funcs[node.name] = node
        elif isinstance(node, ast.ClassDef):
            classes[node.name] = node
    return funcs, classes


def params(fn_node):
    a = fn_node.args
    pos = [x.arg for x in a.posonlyargs + a.args]
    kwonly = [x.arg for x in a.kwonlyargs]
    defaults = {}
    for arg, d in zip(a.args[len(a.args) - len(a.defaults) :], a.defaults, strict=True):
        defaults[arg.arg] = ast.literal_eval(d) if not isinstance(d, ast.Call) else "call"
    for arg, d in zip(a.kwonlyargs, a.kw_defaults, strict=True):
        if d is not None:
            defaults[arg.arg] = ast.literal_eval(d) if not isinstance(d, ast.Call) else "call"
    return pos, kwonly, defaults, a.vararg is not None, a.kwarg is not None


def runtime_params(obj):
    sig = inspect.signature(obj)
    pos, kwonly, defaults = [], [], {}
    var, kw = False, False
    for p in sig.parameters.values():
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD):
            pos.append(p.name)
        elif p.kind is p.KEYWORD_ONLY:
            kwonly.append(p.name)
        elif p.kind is p.VAR_POSITIONAL:
            var = True
        elif p.kind is p.VAR_KEYWORD:
            kw = True
        if p.default is not p.empty:
            defaults[p.name] = (
                p.default if not isinstance(p.default, tuple | list) or p.default else p.default
            )
    return pos, kwonly, defaults, var, kw


def same_defaults(stub, real):
    out = {}
    for k, v in stub.items():
        out[k] = v if v != "call" else real.get(k)
    norm = lambda d: {k: (tuple(v) if isinstance(v, list) else v) for k, v in d.items()}  # noqa: E731
    return norm(out) == norm(real)


def test_public_names_match_stub():
    funcs, classes = stub_surface()
    # The stub names the three error types in its "Errors raised by name" line.
    errors = {"RecipeConflict", "VersionGone", "PermissionDenied"}
    assert all(e in STUB.read_text() for e in errors)
    expected = set(funcs) | set(classes) | errors
    exported = set(fg.__all__)
    assert exported == expected, f"extra: {exported - expected}, missing: {expected - exported}"
    for feature in ("cache", "graph", "tables", "workers"):
        importlib.import_module(f"fieldgraph.{feature}")
    assert {n for n in dir(fg) if not n.startswith("_")} == expected


def test_functions_match_stub():
    funcs, _ = stub_surface()
    for name, node in funcs.items():
        spos, skw, sdef, svar, skwarg = params(node)
        rpos, rkw, rdef, rvar, rkwarg = runtime_params(getattr(fg, name))
        assert (spos, skw, svar, skwarg) == (rpos, rkw, rvar, rkwarg), name
        assert same_defaults(sdef, rdef), (name, sdef, rdef)


def test_class_methods_match_stub():
    _, classes = stub_surface()
    for cname, cnode in classes.items():
        cls = getattr(fg, cname)
        for item in cnode.body:
            if isinstance(item, ast.FunctionDef):
                assert hasattr(cls, item.name), f"{cname}.{item.name} missing"
                attr = inspect.getattr_static(cls, item.name)
                if isinstance(attr, property):
                    continue
                if item.name.startswith("__") and item.name not in (
                    "__init__",
                    "__call__",
                    "__getitem__",
                    "__setitem__",
                    "__delitem__",
                    "__iter__",
                ):
                    continue
                spos, skw, sdef, svar, skwarg = params(item)
                rpos, rkw, rdef, rvar, rkwarg = runtime_params(getattr(cls, item.name))
                assert (spos, skw, svar, skwarg) == (rpos, rkw, rvar, rkwarg), f"{cname}.{item.name}"
                assert same_defaults(sdef, rdef), (cname, item.name, sdef, rdef)
        public = {n for n, v in vars(cls).items() if not n.startswith("_")}
        stubbed = {i.name for i in cnode.body if isinstance(i, ast.FunctionDef)} | {
            i.target.id for i in cnode.body if isinstance(i, ast.AnnAssign)
        }
        assert public <= stubbed, f"{cname} has public names not in the stub: {public - stubbed}"


def test_errors_are_exceptions():
    for e in (fg.RecipeConflict, fg.VersionGone, fg.PermissionDenied):
        assert issubclass(e, Exception)


def test_unknown_keywords_are_errors():
    import pytest

    with pytest.raises(TypeError):
        fg.op(len, nmae="x")
    with pytest.raises(TypeError):
        fg.Batch(max_item=3)


def test_package_stub_is_the_frozen_api():
    pkg_stub = pathlib.Path(fg.__file__).with_name("__init__.pyi")
    assert pkg_stub.read_text() == STUB.read_text()
