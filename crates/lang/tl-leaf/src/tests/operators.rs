//! Code that an import runs without a call, and objects handed around.
use super::effects::hash;

/// Whether `f`, which returns `body`, changes with the `#` in `lines`.
fn follows(lines: &str, body: &str, modules: &[(&str, &str)]) -> bool {
    let op = |n: &str| {
        let lines = lines.replace('#', n);
        hash(&format!("{lines}\ndef f(x: int) -> int:\n    return x * {body}\n"), modules)
    };
    op("3") != op("7")
}

#[test]
fn operators_on_import_count_like_calls() {
    // Regression: only call expressions were taken for code that runs.
    let pipe =
        "SEEN = []\nclass Pipe:\n    def __rshift__(self, n):\n        SEEN.append(n)\nPIPE = Pipe()\n";
    for (lines, body) in [
        ("from collections import defaultdict\nSEEN = defaultdict(int)\nFIRST = SEEN['#']", "len(SEEN)"),
        ("SEEN = iter(range(9))\nFOUND = # in SEEN", "len(list(SEEN))"),
        ("SEEN = iter(range(9))\nREST = [n for n in SEEN if n < #]", "len(list(SEEN))"),
        (&format!("{pipe}DONE = PIPE >> #"), "len(SEEN)"),
        (&format!("{pipe}DONE = Pipe() >> #"), "len(SEEN)"),
        (&format!("{pipe}DONE = f'{{PIPE >> #}}'"), "len(SEEN)"),
    ] {
        assert!(follows(lines, body, &[]), "{lines}");
        assert!(!follows(lines, "2", &[]), "{lines}");
    }
    // Constants run nothing, and neither do those of another module.
    let conf = [("ops/rates.py", "RATE = 2\nSIZES = (1, 2 * 3)\nTABLE = {1: 2}\nclass Base: pass\n")];
    for lines in [
        "RATE = 60 * 60\nOTHER = RATE * #",
        "from ops.rates import RATE\nOTHER = RATE * #",
        "from ops import rates\nOTHER = rates.SIZES[0] * #",
        "import ops.rates as rates\nclass Other(rates.Base):\n    n = #",
        "import math\nOTHER = math.pi * #",
        "RATE = [1]\nOther = list[RATE] | None | #",
    ] {
        assert!(!follows(lines, "2", &conf), "{lines}");
    }
    assert!(follows("from ops.rates import TABLE\nOTHER = TABLE[#]", "2", &conf));
}

#[test]
fn constructors_count_for_the_members_they_use() {
    // Regression: only a direct `self.method()` was followed.
    let class = |body: &str| {
        format!("SEEN = {{}}\ndef note(x):\n    SEEN['a'] = x.n\nclass Setup:\n{body}\nSETUP = Setup(#)")
    };
    let property = "    @property\n    def rate(self): return 1\n    @rate.setter\n    def rate(self, n): SEEN['a'] = n\n";
    for body in [
        format!("{property}    def __init__(self, n):\n        self.rate = n"),
        "    def __setattr__(self, name, n): SEEN[name] = n\n    def __init__(self, n):\n        self.rate = n".into(),
        "    def __len__(self): return SEEN.setdefault('a', 1)\n    def __init__(self, n):\n        len(self)".into(),
        "    def __init__(self, n):\n        self.n = n\n        note(self)".into(),
    ] {
        assert!(follows(&class(&body), "len(SEEN)", &[]), "{body}");
    }
    let inherited = "SEEN = {}\nclass Base:\n    @property\n    def rate(self): return 1\n    @rate.setter\n    def rate(self, n): SEEN['a'] = n\nclass Setup(Base):\n    def __init__(self, n):\n        self.rate = n\nSETUP = Setup(#)";
    assert!(follows(inherited, "len(SEEN)", &[]));
    // A plain member stays inside the new object.
    let plain = class("    def rate(self): return SEEN\n    def __init__(self, n):\n        self.n = n");
    assert!(!follows(&plain, "len(SEEN)", &[]));
}

#[test]
fn a_package_counts_in_every_file_it_is_handed_to() {
    // Regression: attributes counted only in the file that imports the package.
    let sub = "def g(x):\n    return x\ndef h(x):\n    return x * 3\n";
    let changes = |helper: &str, body: &str| {
        let op = format!(
            "from ops import kit\nfrom ops.kit.sub import g\nfrom ops.use import use\ndef f(x: int) -> int:\n    return {body}\n"
        );
        let with = |sub: &str| {
            hash(&op, &[("ops/kit/__init__.py", ""), ("ops/kit/sub.py", sub), ("ops/use.py", helper)])
        };
        with(sub) != with(&sub.replace("* 3", "* 7"))
    };
    let call = "g(x) + use(kit, x)";
    assert!(changes("def use(k, x):\n    return k.sub.h(x)\n", call));
    assert!(changes("def use(k, x):\n    return getattr(k, 'sub').h(x)\n", call));
    assert!(changes("def use(k, x, name='sub'):\n    return getattr(k, name).h(x)\n", call));
    assert!(changes(
        "def use(k, x):\n    match k:\n        case object(sub=s):\n            return s.h(x)\n",
        call
    ));
    assert!(!changes("def use(k, x):\n    return x\n", call));
}

#[test]
fn a_class_that_draws_a_random_number_keeps_its_place() {
    // Regression: only `random.seed` counted as a change of the generator.
    for draw in ["random.random()", "random.gauss(0, 1)"] {
        let op = |classes: [&str; 2]| {
            let class = |name| format!("class {name}:\n    noise = {draw}\n");
            hash(
                &format!(
                    "import random\nrandom.seed(1)\n{}{}def f(x: int) -> float:\n    return x * Price.noise\n",
                    class(classes[0]),
                    class(classes[1]),
                ),
                &[],
            )
        };
        assert_ne!(op(["Price", "Size"]), op(["Size", "Price"]), "{draw}");
    }
}

#[test]
fn quoted_types_count_at_any_depth() {
    // Regression: only an annotation that was one whole string was read.
    for ty in ["'list[Item]'", "list['Item']", "dict[str, 'Item | None'] | None", "\"list['Item']\""] {
        let lines = format!("class Item:\n    price: int = #\nclass Order:\n    items: {ty}\n");
        assert!(follows(&lines, "len(get_type_hints(Order))", &[]), "{ty}");
        assert!(!follows(&lines, "2", &[]), "{ty}");
    }
}

#[test]
fn a_constructor_that_changes_its_class_counts() {
    // Regression: such an object was taken for one nobody can see.
    for (line, read) in [
        ("Rule.names.append(name)", "len(Rule.names)"),
        ("self.names.append(name)", "len(Rule.names)"),
        ("self.names[0] = name", "len(Rule.names)"),
        ("self.__class__.count += name", "Rule.count"),
        ("setattr(Rule, 'count', name)", "Rule.count"),
    ] {
        let lines = format!(
            "class Rule:\n    names = []\n    count = 0\n    def __init__(self, name):\n        {line}\nFIRST = Rule(#)"
        );
        assert!(follows(&lines, read, &[]), "{line}");
        assert!(!follows(&lines, "2", &[]), "{line}");
    }
    let own = "class Rule:\n    names = ()\n    def __init__(self, name):\n        self.names = []\n        self.names.append(name)\nFIRST = Rule(#)";
    assert!(!follows(own, "len(Rule.names)", &[]));
}

#[test]
fn a_function_that_patches_a_library_counts() {
    // Regression: only a few modules were known to have state.
    for (import, line) in [
        ("import json", "json.JSONEncoder.default = lambda e, o: n"),
        ("import json", "setattr(json.JSONEncoder, 'default', lambda e, o: n)"),
        ("import calendar", "calendar.setfirstweekday(n)"),
        ("import urllib.parse", "urllib.parse.uses_netloc.append(n)"),
        ("from calendar import setfirstweekday", "setfirstweekday(n)"),
    ] {
        let lines = format!("{import}\ndef install(n):\n    {line}\nREADY = install(#)");
        assert!(follows(&lines, "2", &[]), "{line}");
    }
    for (import, line) in [
        ("import json", "out = []; out.append(json.dumps(n))"),
        ("import functools", "return functools.update_wrapper(lambda: n, len)"),
    ] {
        let lines = format!("{import}\ndef build(n):\n    {line}\nREADY = build(#)");
        assert!(!follows(&lines, "2", &[]), "{line}");
    }
}

#[test]
fn a_script_block_and_unread_constants_leave_operations_alone() {
    assert!(!follows("if __name__ == '__main__':\n    print(#)", "2", &[]));
    assert!(follows("if __name__ == '__main__':\n    A = 1\nelse:\n    A = #", "2", &[]));
    assert!(!follows("A, B = #, 2", "B", &[]));
    assert!(follows("A, B = #, 2", "A", &[]));
}
