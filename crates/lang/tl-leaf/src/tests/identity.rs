//! Which Python edits change the identity of an operation.
use super::{inspect, vfs};

fn hash(source: &str, name: &str) -> String {
    inspect(&vfs(&[("op.py", source)]), "op.py", name).unwrap().hash
}

/// Whether replacing `old` by `new` changes the identity of `name`.
fn changes(source: &str, name: &str, old: &str, new: &str) -> bool {
    assert!(source.contains(old), "{old}");
    hash(source, name) != hash(&source.replacen(old, new, 1), name)
}

#[test]
fn class_bodies_read_globals_until_they_assign_the_name() {
    // Regression: every name assigned in a class body counted as local, so an
    // edited global behind `RATE = RATE` left the stale result cached.
    let class = |body: &str| {
        format!(
            "RATE = 2\ndef scale(x):\n    return x * 3\nclass Op:\n{body}\n    def __call__(self, x: int) -> int:\n        return x\n"
        )
    };
    for body in [
        "    RATE = RATE",
        "    RATE += 1",
        "    RATE: int = RATE",
        "    OTHER = RATE\n    RATE = 7",
        "    if RATE:\n        RATE = 7",
        "    def rate(self, r=RATE): return r\n    RATE = 7",
    ] {
        assert!(changes(&class(body), "Op", "RATE = 2", "RATE = 5"), "{body}");
    }
    assert!(changes(&class("    scale = staticmethod(scale)"), "Op", "x * 3", "x * 4"));
    // The global is not read once the class has its own value.
    for body in ["    RATE = 7\n    OTHER = RATE", "    RATE = 7", "    RATE = 7\n    RATE += 1"] {
        assert!(!changes(&class(body), "Op", "RATE = 2", "RATE = 5"), "{body}");
    }
    // A method sees the global, never the class member.
    let method = "RATE = 2\nclass Op:\n    RATE = 7\n    def __call__(self, x: int) -> int:\n        return x * RATE\n";
    assert!(changes(method, "Op", "RATE = 2", "RATE = 5"));
    let nested = "RATE = 2\ndef f(x: int) -> int:\n    RATE = 3\n    class Inner:\n        RATE = RATE\n    return Inner.RATE\n";
    assert!(changes(nested, "f", "RATE = 2", "RATE = 5"));
}

#[test]
fn import_time_statement_order_is_part_of_the_code() {
    // Regression: named statements were hashed by name, so moving a rebinding
    // across the statement that reads it kept the stale result.
    let op = "def f(x: int) -> int:\n    return x * SCALE + len(ITEMS)\n";
    let program = |lines: &str| hash(&format!("{lines}{op}"), "f");
    let base = program("BASE = 2\nITEMS = []\nSCALE = BASE * 10\nBASE += 1\n");
    assert_ne!(base, program("BASE = 2\nITEMS = []\nBASE += 1\nSCALE = BASE * 10\n"));
    let rebound = program("BASE = 2\nITEMS = []\nSCALE = BASE * 10\nBASE = 3\n");
    assert_ne!(rebound, program("BASE = 2\nITEMS = []\nBASE = 3\nSCALE = BASE * 10\n"));
    let first = program("SOURCE = iter([1, 2])\nITEMS = [next(SOURCE)]\nSCALE = next(SOURCE)\n");
    assert_ne!(first, program("SOURCE = iter([1, 2])\nSCALE = next(SOURCE)\nITEMS = [next(SOURCE)]\n"));
}

#[test]
fn moving_independent_definitions_keeps_the_identity() {
    let imports = "from dataclasses import dataclass\n";
    let parts = [
        "BASE = 2\n",
        "SCALE = 10\n",
        "def helper(x: int, by: int = 1) -> int:\n    return x * BASE + by\n",
        "@dataclass\nclass A:\n    x: int\n",
        "@dataclass\nclass B:\n    y: int\n",
        "def f(x: int) -> int:\n    return helper(x) * SCALE + A(1).x + B(2).y\n",
    ];
    let forward = hash(&format!("{imports}{}", parts.concat()), "f");
    for i in 0..parts.len() - 1 {
        let mut moved = parts;
        moved.swap(i, i + 1);
        assert_eq!(forward, hash(&format!("{imports}{}", moved.concat()), "f"), "{i}");
    }
    let backward: String = parts.iter().rev().copied().collect();
    assert_eq!(forward, hash(&format!("{imports}{backward}"), "f"));
    // Statements the operation never reaches do not count either.
    assert_eq!(forward, hash(&format!("{imports}UNUSED = 1\n{}UNUSED = 2\n", parts.concat()), "f"));
}

#[test]
fn global_names_skip_the_locals_of_outer_functions() {
    // Regression: a local of an outer function hid the module constant that an
    // inner function reads through `global`.
    let nested = |declare: &str| {
        format!(
            "RATE = 2\ndef f(x: int) -> int:\n    RATE = 1\n    def g():\n        {declare} RATE\n        return RATE\n    return x * g()\n"
        )
    };
    assert!(changes(&nested("global"), "f", "RATE = 2", "RATE = 5"));
    assert!(!changes(&nested("nonlocal"), "f", "RATE = 2", "RATE = 5"));
    // The declaration also holds for functions inside the declaring one.
    let deep = "RATE = 2\ndef f(x: int) -> int:\n    RATE = 1\n    def g():\n        global RATE\n        return lambda: RATE\n    return x * g()()\n";
    assert!(changes(deep, "f", "RATE = 2", "RATE = 5"));
}

/// The hash of `f` in `ops/op.py` next to the given modules.
fn hash_with(op: &str, modules: &[(&str, &str)]) -> String {
    let mut files = vec![("ops/op.py", op)];
    files.extend_from_slice(modules);
    inspect(&vfs(&files), "ops/op.py", "f").unwrap().hash
}

#[test]
fn the_last_import_of_a_name_wins() {
    // Regression: imports were left out of the order, also a star import that
    // rebinds a name.
    let modules = [("ops/a.py", "def scale(x): return x\n"), ("ops/b.py", "def scale(x): return -x\n")];
    let op = "def f(x: int) -> int:\n    return scale(x)\n";
    let program = |lines: &[&str]| hash_with(&format!("{}{op}", lines.concat()), &modules);
    let (a, b) = ("from ops.a import scale\n", "from ops.b import scale\n");
    let (star, own) = ("from ops.b import *\n", "def scale(x): return x + 1\n");
    assert_ne!(program(&[a, b]), program(&[b, a]));
    assert_ne!(program(&[a, star]), program(&[star, a]));
    assert_ne!(program(&[own, star]), program(&[star, own]));
    // Names on the same side of the star import may still change places.
    let (one, two) = ("ONE = 1\n", "TWO = 2\n");
    let op = |lines: &[&str]| {
        hash_with(
            &format!("{}def f(x: int) -> int:\n    return scale(x) + ONE + TWO\n", lines.concat()),
            &modules,
        )
    };
    assert_eq!(op(&[star, one, two]), op(&[star, two, one]));
}

#[test]
fn unread_imports_count_for_what_they_do() {
    // Regression: a module imported only to patch another one was ignored.
    let op = "import ops.patch\nfrom ops.conf import C\ndef f(x: int) -> int:\n    return x * C.rate\n";
    let conf = ("ops/conf.py", "class C:\n    rate = 1\n");
    let with = |patch: &str| hash_with(op, &[conf, ("ops/patch.py", patch)]);
    let patch = "from ops.conf import C\nRATE = 4\nUNUSED = 1\nC.rate = RATE\n";
    assert_ne!(with(patch), with(&patch.replace("RATE = 4", "RATE = 5")));
    assert_eq!(with(patch), with(&patch.replace("UNUSED = 1", "UNUSED = 2")));
    // Also when another unread module imports it.
    let chain =
        |patch: &str| hash_with(op, &[conf, ("ops/patch.py", "import ops.deep\n"), ("ops/deep.py", patch)]);
    assert_ne!(chain(patch), chain(&patch.replace("RATE = 4", "RATE = 5")));
    // One without effects does not count at all.
    let pure = "def helper():\n    return 1\n";
    assert_eq!(with(pure), with(&pure.replace("return 1", "return 2")));
    assert_eq!(with(pure), hash_with(op, &[conf, ("ops/patch.py", "")]));
}

#[test]
fn module_getattr_answers_for_missing_names() {
    let op = "from ops.lib import RATE\ndef f(x: int) -> int:\n    return x * RATE\n";
    let lazy = "OTHER = 1\ndef __getattr__(name):\n    return 2\n";
    let with = |lib: &str| hash_with(op, &[("ops/lib.py", lib)]);
    assert_ne!(with(lazy), with(&lazy.replace("return 2", "return 5")));
    assert_eq!(with(lazy), with(&lazy.replace("OTHER = 1", "OTHER = 2")));
    // The module's own binding comes first.
    let bound = format!("RATE = 3\n{lazy}");
    assert_eq!(with(&bound), with(&bound.replace("return 2", "return 5")));
}

#[test]
fn whole_number_defaults_of_floats_differ_from_a_written_argument() {
    let source = "def f(x:int, a:float=1, b:float|None=-1, c:float=1.0, d:int=1) -> float: return x";
    let leaf = inspect(&vfs(&[("op.py", source)]), "op.py", "f").unwrap();
    let defaults: Vec<_> = leaf.params.iter().map(|p| p.default_literal.as_deref()).collect();
    assert_eq!(defaults, [None, None, None, Some("1.0"), Some("1")]);
}

#[test]
fn packages_behind_a_requested_extra_belong_to_the_lock() {
    let hash = |requested: &str, version: &str| {
        let lock = format!(
            "version=1
[[package]]
name='app'
source={{virtual='.'}}
dependencies=[{{name='alpha'{requested}}}]
[[package]]
name='alpha'
version='1'
[package.optional-dependencies]
fast=[{{name='beta'}}]
[[package]]
name='beta'
version='{version}'"
        );
        let repo =
            vfs(&[("uv.lock", &lock), ("op.py", "import alpha\ndef f(x:int)->int: return alpha.g(x)")]);
        inspect(&repo, "op.py", "f").unwrap().hash
    };
    assert_ne!(hash(", extra=['fast']", "1"), hash(", extra=['fast']", "2"));
    assert_eq!(hash("", "1"), hash("", "2"), "an extra nobody asks for is not installed");
}

#[test]
fn code_the_syntax_tree_does_not_show_counts() {
    let hash = |op: &str, modules: &[(&str, &str)]| {
        let mut files = vec![("ops/op.py", op)];
        files.extend_from_slice(modules);
        inspect(&vfs(&files), "ops/op.py", "f").unwrap().hash
    };
    // A star import loads the submodules that `__all__` names.
    let star = "from ops.lib import *\ndef f(x: int) -> int:\n    return x * rates.RATE\n";
    let lib = |init: &str, rate: &str, other: &str| {
        let modules =
            [("ops/lib/__init__.py", init), ("ops/lib/rates.py", rate), ("ops/lib/other.py", other)];
        hash(star, &modules)
    };
    for init in
        ["__all__ = ['rates']\n", "__all__ = ['ra' + 'tes']\n", "__all__ = []\n__all__ += ['rates']\n"]
    {
        assert_ne!(lib(init, "RATE = 3\n", ""), lib(init, "RATE = 7\n", ""), "{init}");
    }
    let init = "__all__ = ['rates']\n";
    assert_eq!(lib(init, "RATE = 3\n", "A = 1\n"), lib(init, "RATE = 3\n", "A = 2\n"));
    // The parser reads every lone surrogate as the same character.
    let text = |text: &str| hash(&format!("H = {text}\ndef f(x: int) -> str:\n    return H\n"), &[]);
    assert_ne!(text(r#""\ud83c""#), text(r#""\ud83d""#));
    assert_ne!(text(r#""\ud83c""#), text(r#""\ufffd""#));
    assert_ne!(text(r#""\ud83c\ufffd""#), text(r#""\ufffd\ud83c""#));
    assert_eq!(text(r#""\ud83c""#), text(r#""\uD83C""#));
    // It changes what every annotation of the module evaluates to.
    let op = "class C:\n    a: int\ndef f(x: int) -> str:\n    return str(C.__annotations__)\n";
    let future = format!("from __future__ import annotations\n{op}");
    assert_ne!(hash(op, &[]), hash(&future, &[]));
}

#[test]
fn a_call_in_a_class_body_or_a_default_counts() {
    // Regression: only assignments and call statements of a class counted.
    let op = |lines: &str, body: &str| {
        let lib = "from itertools import count\nIDS = count(1)\n";
        let source = format!("{lines}def f(x: int) -> str:\n    return str({body})\n");
        hash_with(&source, &[("ops/lib.py", lib)])
    };
    let ids = "from itertools import count\nIDS = count(1)\n";
    let imported = "from ops.lib import IDS\n";
    let dog = "class Dog:\n    kind = next(IDS)\n";
    let cat = "class Cat:\n    kind = next(IDS)\n";
    let default = "def other(kind: int = next(IDS)):\n    return kind\n";
    for source in [ids, imported] {
        for before in [cat, default] {
            assert_ne!(
                op(&format!("{source}{before}{dog}"), "Dog.kind"),
                op(&format!("{source}{dog}"), "Dog.kind")
            );
            assert_ne!(
                op(&format!("{source}{before}{dog}"), "Dog.kind"),
                op(&format!("{source}{dog}{before}"), "Dog.kind"),
                "{source}{before}"
            );
        }
        if source == ids {
            assert_eq!(op(&format!("{source}{cat}"), "2"), op(source, "2"));
        }
    }
    let nested = |n: u8| {
        format!("RATES = {{}}\nclass Setup:\n    for name in 'ab':\n        RATES.setdefault(name, {n})\n")
    };
    assert_ne!(op(&nested(3), "RATES"), op(&nested(7), "RATES"));
    // Declarations that leave everything else alone stay out of it.
    for (lines, body) in [
        (
            "from dataclasses import dataclass, field\nLIMIT = 5\n@dataclass\nclass Other:\n    x: int = field(default=LIMIT + #)\n",
            "LIMIT",
        ),
        ("import enum\nLIMIT = 5\nclass Color(enum.Enum):\n    RED = enum.auto()\n    BLUE = #\n", "LIMIT"),
        ("LIMIT = 5\ndef other(x=max(LIMIT, #)):\n    return x\n", "LIMIT"),
        (
            "TABLE = []\ndef register(name):\n    return lambda fn: fn\n@register('a')\ndef other(): return #\n",
            "TABLE",
        ),
    ] {
        let with = |n: &str| op(&lines.replace('#', n), body);
        assert_eq!(with("3"), with("7"), "{lines}");
    }
    let (a, b) = (
        "@dataclass\nclass A:\n    x: int = field(default=1)\n",
        "@dataclass\nclass B:\n    x: int = field(default=2)\n",
    );
    let head = "from dataclasses import dataclass, field\n";
    assert_eq!(op(&format!("{head}{a}{b}"), "A, B"), op(&format!("{head}{b}{a}"), "A, B"));
}
