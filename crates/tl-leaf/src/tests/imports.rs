//! Code that an import runs through another name, a lambda or another file,
//! and the order of what it runs.
use super::{effects::hash, inspect, vfs};

fn op(code: &str, modules: &[(&str, &str)]) -> tl_core::Hash {
    hash(code, modules)
}

/// Whether the operation changes with the `#` in `code`.
fn follows(code: &str) -> bool {
    op(&code.replace('#', "3"), &[]) != op(&code.replace('#', "7"), &[])
}

#[test]
fn names_in_one_import_statement_keep_their_order() {
    // Regression: `from . import p1, p2` swapped kept its results.
    let modules = [
        ("ops/cfg.py", "mode = 0\n"),
        ("ops/p1.py", "from ops import cfg\ncfg.mode = 1\nA = 1\n"),
        ("ops/p2.py", "from ops import cfg\ncfg.mode = 2\nB = 1\n"),
    ];
    let with = |import: &str| {
        op(
            &format!(
                "from ops import cfg\n{import}\ndef f(x: int) -> int:\n    return cfg.mode + p1.A + p2.B\n"
            ),
            &modules,
        )
    };
    assert_ne!(with("from ops import p1, p2"), with("from ops import p2, p1"));
    assert_ne!(with("import ops.p1 as p1, ops.p2 as p2"), with("import ops.p2 as p2, ops.p1 as p1"));
    let plain = |import: &str| {
        op(&format!("{import}\ndef f(x: int) -> int:\n    return json.loads('1') + math.pi\n"), &[])
    };
    assert_eq!(plain("import json, math"), plain("import math, json"));
}

#[test]
fn a_default_argument_is_read_before_or_after_a_change() {
    // Regression: a function counted as free to move.
    let modules = [("ops/cfg.py", "RATE = 1\n"), ("ops/p1.py", "from ops import cfg\ncfg.RATE = 5\nA = 1\n")];
    let def = "def f(x: int, r: int = cfg.RATE) -> int:\n    return x * r\n";
    let import = "from ops import cfg\n";
    for change in ["cfg.RATE = 5\n", "from ops import p1\n", "def g():\n    cfg.RATE = 5\nDONE = g()\n"] {
        let before = op(&format!("{import}{change}{def}"), &modules);
        assert_ne!(before, op(&format!("{import}{def}{change}"), &modules), "{change}");
    }
    let class = "class A:\n    r = cfg.RATE\n";
    let body = "def f(x: int) -> int:\n    return x * A.r\n";
    assert_ne!(
        op(&format!("{import}cfg.RATE = 5\n{class}{body}"), &modules),
        op(&format!("{import}{class}cfg.RATE = 5\n{body}"), &modules)
    );
}

#[test]
fn code_that_an_import_runs_counts_under_any_name() {
    let rule = "class Rule:\n    names = []\n    def __init__(self, n):\n        Rule.names.append(n)\n";
    let body = "def f(x: int) -> int:\n    return x + len(Rule.names)\n";
    let seen = "SEEN = []\n";
    let used = "def f(x: int) -> int:\n    return x + len(SEEN)\n";
    for code in [
        format!("{rule}Alias = Rule\nFIRST = Alias(#)\n{body}"),
        format!("{seen}DONE = list(map(lambda row: SEEN.append(row), [#]))\n{used}"),
        format!("{seen}ADD = lambda row: SEEN.append(row)\nDONE = ADD(#)\n{used}"),
        "class A:\n    def g(self):\n        return __RATE\n_A__RATE = #\ndef f(x: int) -> int:\n    return A().g() * x\n"
            .into(),
    ] {
        assert!(follows(&code), "{code}");
    }
    // Handing out a lambda alone runs nothing.
    assert!(!follows(&format!("{seen}ADD = lambda row: SEEN.append(#)\n{used}")));
}

#[test]
fn a_library_changed_through_a_local_name_or_argument_counts() {
    let used = "def f(x: int) -> str:\n    return json.dumps(x)\n";
    for patch in [
        "def patch():\n    enc = json.JSONEncoder\n    enc.default = lambda s, o: #\nDONE = patch()\n",
        "def patch(enc):\n    enc.default = lambda s, o: #\nDONE = patch(json.JSONEncoder)\n",
    ] {
        assert!(follows(&format!("import json\n{patch}{used}")), "{patch}");
    }
    // A new object of its own changes nothing for the others.
    let own = "def make():\n    row = json.loads('{}')\n    row['a'] = #\n    return row\nROW = make()\n";
    assert!(!follows(&format!("import json\n{own}{used}")));
    // The function that changes the library lives in another file.
    let with = |n: &str, get: &str| {
        let setup =
            format!("import decimal\nSCALE = 7\ndef init():\n{get} = {n}\n    return 1\nREADY = init()\n");
        let code = "from decimal import Decimal\nfrom ops.setup import SCALE\ndef f(x: int) -> str:\n    return str(Decimal(x) / SCALE)\n";
        op(code, &[("ops/setup.py", &setup)])
    };
    for get in ["    decimal.getcontext().prec", "    ctx = decimal.getcontext()\n    ctx.prec"] {
        assert_ne!(with("3", get), with("7", get), "{get}");
    }
}

#[test]
fn quoted_types_count_behind_an_alias() {
    let code = |alias: &str| {
        format!(
            "from dataclasses import dataclass\nfrom typing import get_type_hints\n@dataclass\nclass Item:\n    p: int = #\n{alias}\n@dataclass\nclass Order:\n    items: Items\ndef f(x: int) -> str:\n    return str(get_type_hints(Order))\n"
        )
    };
    for alias in
        ["Items = list['Item']", "Items = 'Item'", "Items: type = list['Item']", "type Items = list['Item']"]
    {
        assert!(follows(&code(alias)), "{alias}");
    }
}

#[test]
fn a_library_configured_in_another_module_counts() {
    // Regression: only settings of the standard library did.
    let hash = |setup: &str, op: &str| {
        let lock = "version=1\n[[package]]\nname='demo'\nversion='0'\nsource={virtual='.'}\ndependencies=[{name='mpmath'}]\n[[package]]\nname='mpmath'\nversion='1'\n";
        let project = "[project]\nname='demo'\nversion='0'\ndependencies=['mpmath']\n";
        let files =
            [("pyproject.toml", project), ("uv.lock", lock), ("ops/setup.py", setup), ("ops/op.py", op)];
        inspect(&vfs(&files), "ops/op.py", "f").unwrap().hash
    };
    let body = "from mpmath import mp, sqrt\ndef f(x: int) -> str:\n    return str(sqrt(x))\n";
    for setup in [
        "from mpmath import mp\ndef configure(n):\n    mp.dps = n\n    return n\nDIGITS = configure(#)\n",
        "import mpmath\nOLD = mpmath.set_digits(#)\n",
        "from mpmath import set_digits\nOLD = set_digits(#)\n",
        "from mpmath import mp\nclass Setup:\n    def __init__(self, n):\n        mp.dps = n\nDONE = Setup(#)\n",
    ] {
        let setup = format!("{setup}NAME = 1\n");
        for import in ["import ops.setup\n", "from ops.setup import NAME\n"] {
            let with = |n: &str| hash(&setup.replace('#', n), &format!("{import}{body}"));
            assert_ne!(with("3"), with("9"), "{setup}{import}");
        }
    }
    let unread = |n: &str| {
        hash(
            &format!("import mpmath\nA = mpmath.sqrt({n})\nNAME = 1\n"),
            &format!("from ops.setup import NAME\n{body}"),
        )
    };
    assert_eq!(unread("3"), unread("9"));
}

#[test]
fn a_package_offers_only_the_names_that_are_read() {
    // Regression: `from .area import area` inside the package read all of it.
    let init = "from .area import area\nfrom .label import label\n";
    let area = "from .shared import UNIT\ndef area(x):\n    return x * UNIT\n";
    let hash = |label: &str, shared: &str, import: &str, call: &str| {
        let modules = [
            ("ops/lib/__init__.py", init),
            ("ops/lib/area.py", area),
            ("ops/lib/shared.py", shared),
            ("ops/lib/label.py", label),
        ];
        op(&format!("{import}\ndef f(x: int) -> int:\n    return {call}\n"), &modules)
    };
    let label = |n: u8| format!("def label(x):\n    return x + {n}\n");
    for (import, call, whole) in [
        ("from .lib import area", "area(x)", false),
        ("from ops.lib import area", "area(x)", false),
        ("from ops.lib.area import area", "area(x)", false),
        ("import ops.lib.area", "ops.lib.label(x)", true),
        ("from . import lib", "lib.label(x)", true),
    ] {
        let base = hash(&label(1), "UNIT = 1\n", import, call);
        assert_eq!(base != hash(&label(2), "UNIT = 1\n", import, call), whole, "{import}");
        if !whole {
            assert_ne!(base, hash(&label(1), "UNIT = 2\n", import, call), "{import}");
            // It still runs.
            let acts = "import json\ndef go(n):\n    json.JSONEncoder.default = n\nDONE = go(#)\ndef label(x):\n    return x\n";
            let run = |n: &str| hash(&acts.replace('#', n), "UNIT = 1\n", import, call);
            assert_ne!(run("1"), run("2"), "{import}");
        }
    }
}

#[test]
fn what_a_function_object_keeps_counts() {
    // Regression: only classes and variables could change on import.
    let scaled = "def scaled(x):\n    return x * scaled.rate\ndef other(x):\n    return x\n";
    let used = "def f(x: int) -> int:\n    return scaled(x)\n";
    for change in [
        "def configure(n):\n    scaled.rate = n\n    return n\nREADY = configure(#)\n",
        "def configure(n):\n    setattr(scaled, 'rate', n)\n    return n\nREADY = configure(#)\n",
        "def put(g, n):\n    g.rate = n\n    return n\nREADY = put(scaled, #)\n",
        "READY = setattr(scaled, 'rate', #)\n",
    ] {
        assert!(follows(&format!("{scaled}{change}{used}")), "{change}");
    }
    assert!(!follows(&format!("{scaled}READY = other(#)\n{used}")));
    let first = |default: &str| {
        format!(
            "def first(x, seen={default}):\n    seen.append(x)\n    return seen[0]\nSTART = first(#)\ndef f(x: int) -> int:\n    return first(x)\n"
        )
    };
    assert!(follows(&first("[]")));
    assert!(follows(&format!("SEEN = []\n{}", first("SEEN"))));
}

#[test]
fn names_bound_through_the_namespace_count() {
    let used = "def f(x: int) -> int:\n    return x * RATE\n";
    for bind in [
        "globals()['RATE'] = n",
        "globals().update(RATE=n)",
        "globals().update({'RATE': n})",
        "globals()['RA' + 'TE'] = n",
    ] {
        let code = format!("RATE = 1\ndef load(n):\n    {bind}\n    return n\nDONE = load(#)\n{used}");
        assert!(follows(&code), "{bind}");
    }
    assert!(follows(&format!("OLD = globals().setdefault('RATE', #)\n{used}")));
    let other = "def load(n):\n    globals()['OTHER'] = n\n    return n\nDONE = load(#)\n";
    assert!(!follows(&format!("RATE = 1\n{other}{used}")));
}

#[test]
fn a_generic_function_counts_with_its_registrations() {
    let show =
        "from functools import singledispatch\n@singledispatch\ndef show(value):\n    return 'other'\n";
    for register in ["@show.register\ndef _(value: int):", "@show.register(int)\ndef number(value):"] {
        let added = format!("{show}{register}\n    return '#'\n");
        assert!(follows(&format!("{added}def f(x: int) -> str:\n    return show(x)\n")), "{register}");
        assert!(!follows(&format!("{added}def f(x: int) -> str:\n    return str(x)\n")), "{register}");
    }
}

#[test]
fn creating_an_object_runs_its_factories_and_global_statements() {
    // Regression: only the names that a written constructor reads counted.
    let made = |head: &str, factory: &str| {
        let class = format!("class Stage:\n    name: str\n    id: int = field(default_factory={factory})\n");
        let code = |added: &str| {
            op(
                &format!(
                    "from dataclasses import dataclass, field\nimport itertools\n{head}@dataclass\n{class}A = Stage('a')\n{added}B = Stage('b')\ndef f(x: int) -> int:\n    return x * B.id\n"
                ),
                &[],
            )
        };
        code("") != code("C = Stage('c')\n")
    };
    let ids = "IDS = itertools.count(1)\n";
    assert!(made(ids, "lambda: next(IDS)"));
    assert!(made(&format!("{ids}def fresh():\n    return next(IDS)\n"), "fresh"));
    assert!(!made(ids, "lambda: 7"));
    assert!(!made(ids, "list"));

    let total = |body: &str| {
        format!(
            "TOTAL = 0\nclass Rule:\n    def __init__(self, w):\n        global TOTAL\n        {body}\nA = Rule(#)\n"
        )
    };
    let used = "def f(x: int) -> int:\n    return x * TOTAL\n";
    assert!(follows(&format!("{}{used}", total("TOTAL += w"))));
    assert!(follows(&format!("{}{used}", total("TOTAL = w"))));
    assert!(!follows(&format!("{}def f(x: int) -> int:\n    return x\n", total("TOTAL = w"))));
}

#[test]
fn a_module_found_through_sys_counts_whole() {
    for (import, read) in [
        ("import sys\n", "sys.modules[__name__].RATE"),
        ("import sys as system\n", "system.modules[__name__].RATE"),
        ("from sys import modules\n", "modules[__name__].RATE"),
        ("from sys import modules as loaded\n", "loaded[__name__].RATE"),
        ("", "f.__globals__['RATE']"),
    ] {
        assert!(
            follows(&format!("{import}RATE = #\ndef f(x: int) -> int:\n    return x * {read}\n")),
            "{read}"
        );
    }
    let inside = "RATE = #\ndef f(x: int) -> int:\n    from sys import modules\n    return x * modules[__name__].RATE\n";
    assert!(follows(inside));
    let other = "class Net:\n    def modules(self):\n        return [1]\nRATE = #\ndef f(x: int) -> int:\n    return len(Net().modules()) * x\n";
    assert!(!follows(other));
}

#[test]
fn a_module_counts_only_for_the_members_that_are_read() {
    // Regression: an edit of any function of `m` reran the operation.
    let module = "UNIT = 2\ndef g(x):\n    return x * UNIT\ndef h(x):\n    return x * 3\n";
    let run = |import: &str, body: &str, helper: &str, module: &str| {
        let code = format!("{import}\ndef f(x: int) -> int:\n    return {body}\n");
        op(&code, &[("ops/__init__.py", ""), ("ops/m.py", module), ("ops/use.py", helper)])
    };
    let unused = |import: &str, body: &str, helper: &str| {
        run(import, body, helper, module) != run(import, body, helper, &module.replace("* 3", "* 7"))
    };
    for import in ["from . import m", "from ops import m", "import ops.m as m"] {
        assert!(!unused(import, "m.g(x)", ""), "{import}");
        let edited = module.replace("UNIT = 2", "UNIT = 5");
        assert_ne!(run(import, "m.g(x)", "", module), run(import, "m.g(x)", "", &edited), "{import}");
        for body in ["m.h(x)", "getattr(m, 'h')(x)", "m.__dict__['h'](x)", "[k.h(x) for k in [m]][0]"] {
            assert!(unused(import, body, ""), "{import}: {body}");
        }
        assert!(unused(&format!("{import}\nK = m"), "K.h(x)", ""), "{import}");
        assert!(unused(
            &format!("{import}\nfrom .use import use"),
            "use(m, x)",
            "def use(k, x):\n    return k.h(x)\n"
        ));
        assert!(unused(&format!("{import}\nm.g = m.h"), "m.g(x)", ""), "{import}");
        assert!(unused(import, "x + globals()['m'].h(x)", ""), "{import}");
    }
    // Another file takes the module from the one that imports it.
    let helper = "from . import m\ndef use(x):\n    return m.g(x)\n";
    assert!(!unused("from . import use", "use.use(x)", helper));
    assert!(unused("from . import use", "use.use(x) + use.m.h(x)", helper));
    assert!(unused("from .use import use, m", "use(x) + m.h(x)", helper));
    // The second function of a file reads more than the first.
    let two = "from . import m\ndef a(x):\n    return m.g(x)\ndef b(x):\n    return m.h(x)\n";
    assert!(!unused("from .use import a", "a(x)", two));
    assert!(unused("from .use import a\nfrom .use import b", "a(x) + b(x)", two));
}

#[test]
fn imports_for_the_type_checker_do_not_count() {
    // Regression: the module counted although no run imports it.
    let run = |head: &str, module: &str| {
        let code = format!("{head}def f(x: int) -> int:\n    y: \"Row\" = x\n    return y\n");
        op(&code, &[("ops/__init__.py", ""), ("ops/m.py", module)])
    };
    let counts = |head: &str| run(head, "Row = int\nprint(1)\n") != run(head, "Row = int\nprint(2)\n");
    let import = "    from .m import Row\n";
    for head in [
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n",
        "from typing import TYPE_CHECKING as CHECK\nif CHECK:\n",
        "import typing as t\nif t.TYPE_CHECKING:\n",
    ] {
        assert!(!counts(&format!("{head}{import}")), "{head}");
        assert!(counts(&format!("{head}    Row = int\nelse:\n{import}")), "{head}");
    }
    assert!(counts(&format!("TYPE_CHECKING = True\nif TYPE_CHECKING:\n{import}")));
}
