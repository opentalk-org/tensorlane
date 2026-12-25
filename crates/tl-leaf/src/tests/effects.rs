//! What a module does while it is imported is part of the operation.
use super::{InMemoryVfs, inspect, vfs};

const CONF: (&str, &str) = (
    "ops/conf.py",
    "class C:\n    rate = 1\n    @classmethod\n    def set(cls, v):\n        cls.rate = v\ndef install(v):\n    C.rate = v\n",
);

/// The hash of `f` in `ops/op.py`.
pub(super) fn hash(op: &str, modules: &[(&str, &str)]) -> String {
    let mut files = vec![("ops/op.py", op), CONF];
    files.extend_from_slice(modules);
    inspect(&vfs(&files), "ops/op.py", "f").unwrap().hash
}

#[test]
fn a_call_counts_although_nobody_reads_its_result() {
    // Regression: `TOKEN = RATE.set(3)` was skipped because no code reads TOKEN.
    let changes = |lines: &str, body: &str| {
        let op = |n: u8| {
            hash(
                &format!(
                    "{}def f(x: int) -> int:\n    return x * {body}\n",
                    lines.replace('#', &n.to_string())
                ),
                &[],
            )
        };
        op(3) != op(7)
    };
    for lines in [
        "from contextvars import ContextVar\nRATE = ContextVar('r')\nTOKEN = RATE.set(#)\n",
        "RATE = []\nTOKEN = RATE.append(#)\n",
        "RATE = []\ndef setup(n):\n    RATE.append(n)\nTOKEN = setup(#)\n",
        "RATE = []\nTOKEN = setattr(RATE, 'x', #)\n",
    ] {
        assert!(changes(lines, "len(RATE)"), "{lines}");
        assert!(!changes(lines, "2"), "{lines}");
    }
    assert!(changes("import random\nTOKEN = random.seed(#)\n", "random.random()"));
    // It may change what another module of the repository answers.
    assert!(changes("from ops.conf import install\nTOKEN = install(#)\n", "2"));
    // New objects and pure library calls leave everything else alone.
    for lines in [
        "class Config:\n    def __init__(self, n):\n        self.n = n\nRATE = Config(1)\nOTHER = Config(#)\n",
        "import re\nRATE = re.compile('a')\nOTHER = re.compile('#')\n",
        "RATE = 1\nOTHER = sorted([#])\n",
        "RATE = 1\nOTHER = lambda: RATE.set(#)\n",
    ] {
        assert!(!changes(lines, "bool(RATE)"), "{lines}");
    }
}

#[test]
fn imports_with_effects_keep_their_place() {
    // Regression: imports were left out of the order.
    let patch = |rate: u8| format!("from ops.conf import C\nC.rate = {rate}\n");
    let (two, five, named) = (patch(2), patch(5), "from ops.conf import C\nTOKEN = C.set(3)\n");
    let modules = [
        ("ops/pa.py", two.as_str()),
        ("ops/pb.py", five.as_str()),
        ("ops/pc.py", named),
        ("ops/deep.py", "import ops.pa\n"),
        ("ops/pure.py", "def g():\n    return 1\n"),
    ];
    let program = |lines: &[&str]| {
        let op = "def f(x: int) -> int:\n    return x * C.rate + SCALE\n";
        hash(&format!("from ops.conf import C\n{}{op}", lines.concat()), &modules)
    };
    let (scale, pure) = ("SCALE = C.rate\n", "import ops.pure\n");
    for (a, b) in [("ops.pa", "ops.pb"), ("ops.pc", "ops.pb"), ("ops.deep", "ops.pb")] {
        let [a, b] = [a, b].map(|name| format!("import {name}\n"));
        assert_ne!(program(&[&a, &b, scale]), program(&[&b, &a, scale]), "{a}{b}");
        assert_ne!(program(&[&a, scale]), program(&[scale, &a]), "{a}");
    }
    assert_eq!(program(&[pure, scale]), program(&[scale, pure]));
    let edited = [CONF, ("ops/pc.py", &*named.replace('3', "7"))];
    let op = "from ops.conf import C\nimport ops.pc\ndef f(x: int) -> int:\n    return C.rate\n";
    assert_ne!(hash(op, &modules), hash(op, &edited));
}

#[test]
fn submodules_read_through_their_package_count_whole() {
    // Regression: only the name another import asks for was followed.
    let sub = "def g(x):\n    return x\ndef h(x):\n    return x * 3\n";
    let changes = |imports: &str, call: &str| {
        let op = format!("{imports}def f(x: int) -> int:\n    return g(x) + {call}(x)\n");
        let with = |sub: &str| hash(&op, &[("ops/kit/__init__.py", ""), ("ops/kit/sub.py", sub)]);
        with(sub) != with(&sub.replace("* 3", "* 7"))
    };
    assert!(changes("from ops import kit\nfrom ops.kit.sub import g\n", "kit.sub.h"));
    assert!(changes("from ops.kit.sub import g\nfrom ops import kit\n", "kit.sub.h"));
    assert!(changes("import ops.kit\nfrom ops.kit.sub import g\n", "ops.kit.sub.h"));
    assert!(!changes("from ops import kit\nfrom ops.kit.sub import g\n", "abs"));
}

#[test]
fn a_dynamic_lookup_can_read_every_name() {
    let op = |lookup: &str, rate: u8| {
        hash(&format!("import sys\nRATE = {rate}\ndef f(x: int) -> int:\n    return x * {lookup}\n"), &[])
    };
    for lookup in ["globals()['RATE']", "sys.modules[__name__].RATE"] {
        assert_ne!(op(lookup, 3), op(lookup, 7), "{lookup}");
    }
    assert_eq!(op("sys.maxsize", 3), op("sys.maxsize", 7));
}

#[test]
fn walrus_names_and_type_parameters_are_local() {
    let changes = |body: &str| {
        let op = |n: u8| hash(&format!("y = {n}\nT = {n}\n{body}"), &[]);
        op(1) != op(2)
    };
    assert!(!changes("def f(x: int) -> int:\n    if (y := x) > 2:\n        return y\n    return 0\n"));
    assert!(!changes("def f(x: int) -> int:\n    return sum([y := x, 1]) + y\n"));
    assert!(!changes("def g[T](x: T) -> T:\n    return x\ndef f(x: int) -> int:\n    return g(x)\n"));
    assert!(!changes("class G[T]:\n    a: T\ndef f(x: int) -> int:\n    return len(str(G))\n"));
    // One in an inner function leaves the outer name global.
    assert!(changes("def f(x: int) -> int:\n    g = lambda: (y := x)\n    return g() + y\n"));
}

#[test]
fn ast_reachability_and_binding() {
    let mut repo = vfs(&[
        (
            "ops/a.py",
            "from .b import helper\ndef sibling(): return 1\ndef f(x:int)->int: return g(x)\ndef g(x): return helper(x)",
        ),
        ("ops/b.py", "from .c import c\ndef helper(x): return c(x)"),
        ("ops/c.py", "def c(x):return x + 1"),
        ("uv.lock", "version=1"),
    ]);
    let hash = |r: &InMemoryVfs| inspect(r, "ops/a.py", "f").unwrap().hash;
    let original = hash(&repo);
    repo.add("ops/a.py","from .b import helper\ndef sibling(): return 2\ndef f( x: int ) -> int:\n   return g(x) # changed\ndef g(x): return helper(x)");
    assert_eq!(original, hash(&repo));
    repo.add("ops/c.py", "def c(x):return x + 2");
    let changed = hash(&repo);
    assert_ne!(original, changed);
    repo.add("uv.lock", "version=2");
    let locked = hash(&repo);
    assert_ne!(locked, changed);
    repo.add("ops/c.py", "# /// script\n# requires-python = '>=3.13'\n# ///\ndef c(x):return x + 2");
    assert_ne!(locked, hash(&repo));
}

#[test]
fn a_global_counts_wherever_it_is_bound() {
    // Regression: only the assignment target of a statement was looked up.
    for (reads, module) in [
        (true, "RATES = {'pl': (RATE := 5), 'us': 1}"),
        (true, "XS = [(RATE := n) for n in (1, 5)]"),
        (true, "def other(a: int = (RATE := 5)): return a"),
        (true, "class Config:\n    global RATE\n    RATE = 5"),
        (true, "def init():\n    global RATE\n    RATE = 5\nREADY = init()"),
        (true, "def deep():\n    global RATE\n    RATE = 5\ndef init(): deep()\nREADY = init()"),
        // Nobody calls it, or the name stays inside.
        (false, "RATE = 1\ndef init():\n    global RATE\n    RATE = 5"),
        (false, "RATE = 1\ndef other(): return [(RATE := n) for n in (1, 5)]"),
        (false, "RATE = 1\nXS = {'pl': (OTHER := 5)}"),
    ] {
        let op = |value: &str| {
            hash(&format!("{}\ndef f(x: int) -> int: return x * RATE\n", module.replace('5', value)), &[])
        };
        assert_eq!(op("5") != op("6"), reads, "{module}");
    }
}

#[test]
fn a_docstring_counts_only_when_it_is_read() {
    let op = |module: &str, function: &str, body: &str| {
        hash(&format!("'{module}'\ndef f(x: int) -> str:\n    '{function}'\n    return {body}\n"), &[])
    };
    assert_eq!(op("a", "b", "str(x)"), op("c", "d", "str(x)"));
    for body in ["__doc__", "f.__doc__"] {
        assert_ne!(op("a", "b", body), op("c", "b", body), "{body}");
        assert_ne!(op("a", "b", body), op("a", "d", body), "{body}");
    }
}

#[test]
fn a_rebound_global_keeps_its_place() {
    // Regression: only plain assignments counted as a second binding, so
    // swapping them with another form kept the identity.
    for second in [
        "RATE, UNIT = 5, 'kg'\n",
        "if True:\n    RATE = 5\n",
        "for RATE in (5,): pass\n",
        "try:\n    import json as RATE\nexcept ImportError:\n    pass\n",
        "if True:\n    def RATE(): return 5\n",
        "match 5:\n    case RATE: pass\n",
        "READY = init()\n",
        "A = {'x': (RATE := 5)}\n",
        "del RATE\n",
    ] {
        let op = |lines: &str| {
            hash(
                &format!(
                    "def init():\n    global RATE\n    RATE = 5\n{lines}def f(x: int) -> str:\n    return str(RATE)\n"
                ),
                &[],
            )
        };
        assert_ne!(op(&format!("RATE = 1\n{second}")), op(&format!("{second}RATE = 1\n")), "{second}");
    }
    // Names bound once can move.
    let op = |lines: &str| hash(&format!("{lines}def f(x: int) -> int:\n    return RATE + BASE\n"), &[]);
    assert_eq!(op("RATE = 1\nBASE = 2\n"), op("BASE = 2\nRATE = 1\n"));
}

#[test]
fn a_change_through_another_object_counts() {
    // Regression: the search ended at the first name a statement reads.
    let changes = |lines: &str, modules: &[(&str, &str)], body: &str| {
        let op = |n: &str| {
            let modules =
                modules.iter().map(|(name, code)| (*name, code.replace('#', n))).collect::<Vec<_>>();
            let modules = modules.iter().map(|(name, code)| (*name, code.as_str())).collect::<Vec<_>>();
            hash(
                &format!("{}def f(x: int) -> str:\n    return str({body})\n", lines.replace('#', n)),
                &modules,
            )
        };
        op("3") != op("7")
    };
    for lines in [
        "RATES = {}\nalias = RATES\nDONE = alias.update(a=#)\n",
        "RATES = {}\nput = RATES.update\nDONE = put(a=#)\n",
        "RATES = {}\nclass Entry:\n    def __init__(self, n): RATES['a'] = n\nE = Entry(#)\n",
        "RATES = {}\nclass Base:\n    def __init__(self, n): RATES['a'] = n\nclass Entry(Base): pass\nE = Entry(#)\n",
        "RATES = {}\nclass Setup:\n    RATES['a'] = #\n",
        "RATES = {}\nclass Setup:\n    RATES.update(a=#)\n",
        "def init():\n    global RATES\n    def RATES(): return #\nREADY = init()\n",
        "def init():\n    global RATES\n    match #:\n        case RATES: pass\nREADY = init()\n",
    ] {
        assert!(changes(lines, &[], "RATES"), "{lines}");
        assert!(!changes(lines, &[], "2"), "{lines}");
    }
    for names in ["locals()", "vars()"] {
        assert!(changes(&format!("RATE = #\nNS = {names}\n"), &[], "NS['RATE']"), "{names}");
    }
    // State of the process reaches code that imports neither module.
    for setup in [
        "import os\nPREV = os.environ.setdefault('RATE', '#')\n",
        "import os\ndef init(): os.environ['RATE'] = '#'\nDONE = init()\n",
        "import mimetypes\nDONE = mimetypes.add_type('a/b#', '.zzq')\n",
        "from random import seed\nDONE = seed(#)\n",
    ] {
        assert!(changes("import ops.setup\n", &[("ops/setup.py", setup)], "2"), "{setup}");
        assert!(changes(setup, &[], "2"), "{setup}");
    }
    for quiet in [
        "import os\nOTHER = os.path.join('a', '#').replace('a', 'b')\n",
        "import os\nOTHER = os.environ.get('#')\n",
        "import logging\nOTHER = logging.getLogger('#')\n",
        "from dataclasses import dataclass, field\n@dataclass\nclass Other:\n    x: int = field(default=#)\n",
    ] {
        assert!(!changes("import ops.setup\n", &[("ops/setup.py", quiet)], "2"), "{quiet}");
        assert!(!changes(quiet, &[], "2"), "{quiet}");
    }
}

#[test]
fn a_docstring_of_another_module_counts_when_it_is_read() {
    let docs = |lines: &str, body: &str, a: &str, b: &str| {
        let module = |doc: &str| format!("def g():\n    '{doc}'\n");
        let op = format!(
            "{lines}from ops.a import g\nfrom ops.b import g as h\ndef f(x: int) -> str:\n    return {body}\n"
        );
        hash(&op, &[("ops/a.py", &module(a)), ("ops/b.py", &module(b))])
    };
    for (lines, body) in [
        ("", "g.__doc__ + h.__doc__"),
        ("", "getattr(g, '__doc__') + getattr(h, '__doc__')"),
        ("import inspect\n", "inspect.getdoc(g) + inspect.getdoc(h)"),
    ] {
        assert_ne!(docs(lines, body, "x", "y"), docs(lines, body, "x", "z"), "{body}");
        assert_ne!(docs(lines, body, "x", "y"), docs(lines, body, "y", "x"), "{body}");
    }
    assert_eq!(docs("", "str(g()) + str(h())", "x", "y"), docs("", "str(g()) + str(h())", "x", "z"));
}

#[test]
fn a_change_made_out_of_sight_counts() {
    // Regression: an import inside a function that runs on import, and methods
    // of an object that a statement only seemed to create, were not followed.
    let changes = |setup: &str| {
        let op = |n: &str| {
            let code = format!(
                "from ops import lib\n{}def f(x: int) -> int:\n    return x * lib.RATE\n",
                setup.replace('#', n)
            );
            hash(&code, &[("ops/lib.py", "RATE = 1\nOTHER = {}\n")])
        };
        op("3") != op("7")
    };
    let class = "class Setup:\n    def load(self): lib.RATE = #\n";
    for setup in [
        "def init():\n    from ops import lib as target\n    target.RATE = #\nDONE = init()\n".to_owned(),
        "class Setup:\n    def __init__(self):\n        from ops import lib as target\n        target.RATE = #\nDONE = Setup()\n".to_owned(),
        format!("{class}DONE = Setup().load()\n"),
        format!("{class}DONE = str(Setup())\n"),
        format!("{class}    def __init__(self): self.load()\nDONE = Setup()\n"),
        format!("{class}    def __init__(me): me.load()\nclass More(Setup): pass\nDONE = More()\n"),
        "class Base:\n    def __init__(self): self.load()\nclass Setup(Base):\n    def load(self): lib.RATE = #\nDONE = Setup()\n".to_owned(),
    ] {
        assert!(changes(&setup), "{setup}");
    }
    // The constructor runs nothing else.
    for quiet in [
        format!("{class}DONE = Setup()\n"),
        format!("{class}    def __init__(self, n='a '): self.n = n.strip()\nDONE = Setup()\n"),
    ] {
        assert!(!changes(&quiet), "{quiet}");
    }
    let env = |n: &str| {
        hash(
            &format!(
                "import os\nclass Setup:\n    def __init__(self): os.environ['RATE'] = '{n}'\nDONE = Setup()\ndef f(x: int) -> int:\n    return x\n"
            ),
            &[],
        )
    };
    assert_ne!(env("3"), env("7"));
}
