"""Code as normalized syntax, the walker's input: a function, lambda or class as its tree with no
docstrings and numbered locals (two lambdas on one line apart), the dotted names and imports it
reads, and each module-level name's assignment source. Source is read as the file is now, so a
reloaded or edited module is read again.
"""

import ast
import copy
import functools
import inspect
import linecache
import operator
import os
import textwrap
import types


def _imports(tree: ast.AST) -> set[str]:
    """The top-level modules a body imports by absolute name."""
    names = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            names |= {a.name.partition(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and not n.level and n.module:
            names.add(n.module.partition(".")[0])
    return names


def _resolve(scope: dict, node: ast.AST):
    chain = _dotted(node) or ["<expr>"]
    return functools.reduce(lambda v, part: getattr(v, part, None), chain[1:], scope.get(chain[0]))


def _dotted(node: ast.AST) -> list[str] | None:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    return [node.id, *reversed(parts)] if isinstance(node, ast.Name) else None


def _chains(tree: ast.AST) -> list[list[str]]:
    """The longest dotted names the tree reads."""
    out = []

    class Visit(ast.NodeVisitor):
        def visit_Attribute(self, node):
            chain = _dotted(node)
            if chain and isinstance(node.ctx, ast.Load):
                out.append(chain)
            else:
                self.generic_visit(node)

        def visit_Name(self, node):
            if isinstance(node.ctx, ast.Load):
                out.append([node.id])

    Visit().visit(tree)
    return out


def _tree(obj) -> ast.AST:
    """The normalized syntax of a function, lambda or class: no docstrings, locals numbered."""
    path = inspect.getsourcefile(obj)
    if path:
        linecache.checkcache(path)  # a reloaded module's source, not the lines cached before
    code = getattr(obj, "__code__", None)
    if obj.__name__ == "<lambda>":  # found in its whole module: its own lines may not parse alone
        params = list(code.co_varnames[: code.co_argcount])
        lambdas = []
        for n in ast.walk(_module_tree(path, _stamp(path))):
            if isinstance(n, ast.Lambda) and n.lineno <= code.co_firstlineno <= n.end_lineno:
                lambdas.append(n)
        lambdas = [n for n in lambdas if list(map(operator.attrgetter("arg"), n.args.args)) == params]
        node = copy.deepcopy(_lambda_at(lambdas, code) or lambdas[0])
    else:
        node = ast.parse(textwrap.dedent(inspect.getsource(obj))).body[0]
    for n in ast.walk(node):
        body = getattr(n, "body", None)
        first = body[0] if isinstance(body, list) and body else None
        if (
            isinstance(first, ast.Expr)
            and isinstance(first.value, ast.Constant)
            and isinstance(first.value.value, str)
        ):
            n.body = body[1:] or [ast.Pass()]
    if code is not None:
        n_params = (
            code.co_argcount + code.co_kwonlyargcount + bool(code.co_flags & 4) + bool(code.co_flags & 8)
        )
        local = (set(code.co_varnames[n_params:]) | set(code.co_cellvars)) - set(code.co_varnames[:n_params])
        numbered: dict[str, str] = {}
        for n in ast.walk(node):
            if isinstance(n, ast.Name) and n.id in local:
                n.id = numbered.setdefault(n.id, f"_{len(numbered)}")
    return node


def _lambda_at(lambdas: list[ast.Lambda], code) -> ast.Lambda | None:
    """The lambda whose body holds `code`'s first body instruction: two on one line differ."""
    body = [(line, col) for line, _, col, _ in code.co_positions() if line is not None and col]
    if not body:
        return None
    at = min(body)
    inside = []
    for n in lambdas:
        if (n.body.lineno, n.body.col_offset) <= at <= (n.body.end_lineno, n.body.end_col_offset):
            inside.append(n)
    return max(inside, key=lambda n: (n.lineno, n.col_offset), default=None)


def _stamp(path: str | None):
    """A source file's change stamp: a reload or edit reads it again."""
    st = os.stat(path) if path and os.path.exists(path) else None
    if path:
        linecache.checkcache(path)
    return st and (st.st_mtime_ns, st.st_size)


@functools.lru_cache(maxsize=64)
def _module_tree(path: str, _stamp) -> ast.Module:
    return ast.parse("".join(linecache.getlines(path)))


def _assignments(module: types.ModuleType) -> dict[str, str]:
    """`_assignments_of` the module's source as its file is now."""
    return _assignments_of(module, _stamp(getattr(module, "__file__", None)))


@functools.lru_cache(maxsize=256)
def _assignments_of(module: types.ModuleType, _stamp) -> dict[str, str]:
    """The normalized source of the top-level assignments to each name of a project module, in
    order: `X = 10` then `X += 1` is both."""
    out = {}
    for node in ast.parse(inspect.getsource(module)).body:
        targets = node.targets if isinstance(node, ast.Assign) else [getattr(node, "target", None)]
        for t in targets:
            if isinstance(t, ast.Name) and getattr(node, "value", None) is not None:
                op = type(node.op).__name__ if isinstance(node, ast.AugAssign) else "="
                prior = out.get(t.id)
                out[t.id] = (
                    f"{op} {ast.dump(node.value)}"
                    if prior is None
                    else f"{prior};{op} {ast.dump(node.value)}"
                )
    return out
