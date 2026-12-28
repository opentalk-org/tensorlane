"""One physical Rust invocation may represent many distinct logical parents."""


def test_vectors(cli, repo):
    (repo / "vector.rs").write_text("""
pub fn children(xs: Vec<i64>) -> Vec<Vec<i64>> {
    xs.into_iter().map(|n| (0..n).map(|k| n*10+k).collect()).collect()
}
pub fn enumerate(xs: Vec<i64>) -> impl Iterator<Item=(i64,i64)> {
    let count = *xs.iter().max().unwrap_or(&0);
    (0..count).flat_map(move |k| {
        let v = xs.clone();
        v.into_iter().enumerate().rev().filter(move |(_,n)| *n>k)
            .map(move |(i,n)| (i as i64,n*10+k))
    })
}
pub fn legs(xs: Vec<i64>) -> Vec<(Vec<i64>,Vec<i64>)> {
    children(xs).into_iter().map(|v| (v, vec![])).collect()
}
pub fn paired(xs: Vec<i64>) -> Vec<Vec<(i64,i64)>> {
    children(xs).into_iter().map(|vs| vs.into_iter().map(|x| (x,-x)).collect()).collect()
}
pub fn paired_iter(xs: Vec<i64>) -> impl Iterator<Item=(i64,(i64,i64))> {
    enumerate(xs).map(|(i,x)| (i,(x,-x)))
}
pub fn indexed_list(xs: Vec<i64>) -> impl IntoIterator<Item=(i64,i64)> {
    enumerate(xs).collect::<Vec<_>>()
}
pub fn reserved(xs: Vec<i64>) -> impl Iterator<Item=(i64,String)> {
    xs.into_iter().take(2).map(|_| (1, String::with_capacity(33<<20)))
}
pub fn surplus(xs: Vec<i64>) -> Vec<Vec<i64>> {
    vec![vec![42]; xs.len()+1]
}
pub fn wrong(xs: Vec<i64>) -> Vec<Vec<i64>> {
    if xs.len()==3 { vec![vec![1],vec![2]] } else { vec![vec![3]; 3] }
}
pub fn invalid(xs: Vec<i64>) -> impl Iterator<Item=(i64,i64)> {
    [(0,1),(if xs.len()==3 { 1 } else { 2 },2)].into_iter()
}
""")
    template = """
from "vector.rs" import children, enumerate, legs, surplus, wrong, invalid, paired, paired_iter, reserved
from "vector.rs" import indexed_list
let t = [2,0,3,1,2]
let flat = children(t.value,@batch<=WIDTH)
let pairs = enumerate(t.value,@batch<=WIDTH)
let collected = indexed_list(t.value,@batch<=WIDTH)
let (first,empty) = legs(t.value,@batch<=WIDTH)
let (pl,pr) = paired(t.value,@batch<=WIDTH)
let (il,ir) = paired_iter(t.value,@batch<=WIDTH)
let over_budget = reserved(t.value,@batch<=3)
let cells = children(t.value group all)
let (ids,items) = enumerate(t.value group all)
let (aa,bb) = legs(t.value group all)
let too_many = surplus(t.value,@batch<=3)
let bad = wrong(t.value,@batch<=3)
let index_bad = invalid(t.value,@batch<=3)
"""
    groups = [list(range(n*10,n*11)) for n in (2,0,3,1,2)]
    ordered = [v for group in groups for v in group]
    interleaved = [(i, groups[i][k]) for k in range(3)
                   for i in reversed(range(len(groups))) if k < len(groups[i])]
    expected = dict(flat=ordered, pairs=ordered, collected=ordered, first=ordered, empty=[],
                    cells=groups, ids=[i for i, _ in interleaved],
                    items=[v for _, v in interleaved], aa=groups, bb=[[]]*5)
    expected.update(pl=ordered, pr=[-x for x in ordered], il=ordered, ir=[-x for x in ordered])
    previous = None
    for width in (3, 1, 8):
        (repo / "pipeline.tlane").write_text(template.replace("WIDTH",str(width)))
        assert cli("check", "--codegen", "--update-lock")["ok"]
        cmd = ("--locked","run","pipeline.tlane",*expected)
        refresh = "; ".join("REFRESH pipeline.tlane:" + name
                            for name in ("flat", "pairs", "collected", "first", "cells", "ids", "aa", "pl", "il"))
        result = cli(*cmd, "--cache", refresh) if previous else cli(*cmd)
        assert result["leases"] >= 8, result
        assert result["status"] == "succeeded", result
        ids = {}
        for name, values in expected.items():
            rows = cli("sql", f'SELECT _pos, _id, value FROM "pipeline.tlane:{name}" ORDER BY _pos')
            actual = [row["value"] for row in rows]
            assert actual == values, (name, width, actual, values)
            assert [r["_pos"] for r in rows] == list(range(len(values)))
            ids[name] = [r["_id"] for r in rows]
            assert len(set(ids[name])) == len(values)
        assert ids["pl"] == ids["pr"]
        assert ids["il"] == ids["ir"]
        assert ids["aa"] == ids["bb"]
        assert ids["ids"] == ids["items"]
        if previous is not None:
            assert previous == ids
        previous = ids
        hit = cli(*cmd)
        assert hit["leases"] == hit["completed_rows"] == 0
        assert hit["git_sha"] != result["git_sha"]
        print("Rust vector outputs", width, len(ids), result["leases"], hit["leases"])
    for name, detail in [("too_many","one result per input"),
                         ("bad","one result per input"), ("index_bad","parent index"),
                         ("over_budget","reorder budget")]:
        result = cli("run", "pipeline.tlane:"+name, code=1)
        assert result["status"] == "failed" and detail in result["error"], result
        assert cli("plan","pipeline.tlane:flat")["destination"] == hit["commit"]


def test_ports(cli, repo):
    """Ports are positional. Their output lengths may differ by parent."""
    (repo / "adjust.rs").write_text("""
pub fn pair(x: i64) -> (i64,i64) { (x*x,x-1) }
pub fn vector(xs: Vec<i64>) -> Vec<(i64,i64)> {
    xs.into_iter().map(pair).collect()
}
pub fn pairs(x: i64) -> impl Iterator<Item=(i64,i64)> {
    (0..x).map(move |i| (x,i))
}
pub fn parts(x: i64) -> (Vec<i64>,Vec<i64>) {
    ((0..x).collect(), if x==0 { vec![9] } else { Vec::new() })
}
pub fn mix(x: i64) -> (Vec<i64>,i64) { (vec![x, x+2],x+1) }
pub fn total(xs: Vec<i64>) -> i64 { xs.iter().sum() }
pub fn split(xs: Vec<i64>) -> (Vec<i64>,Vec<i64>) {
    xs.into_iter().partition(|x| x%2==1)
}
pub fn bounds(xs: impl Iterator<Item=i64>) -> (i64,i64) {
    xs.fold((0,0),|(sum,n),x|(sum+x,n+1))
}
""")
    (repo / "pipeline.tlane").write_text("""
from "adjust.rs" import pair, vector, pairs, parts, mix, total, split, bounds
type Item { k:str, x:int }
let data: Item = [{k:"b",x:3},{k:"a",x:0},{k:"b",x:2},{k:"b",x:9}]
let t = [2,0,3,1]
let (sq,prev) = pair(t.value)
let (squares,previous) = vector(t.value, @batch<=3)
let (xs,indices) = pairs(t.value)
let (many,few) = parts(t.value)
let (mixed,step) = mix(t.value)
let sums = total(mixed.value)
let (odds,evens) = split(data.x group by data.k, @batch=2)
let (subtotal,size) = bounds(data.x group by data.k)
""")
    values = [2, 0, 3, 1]
    expected = dict(
        sq=[x*x for x in values], prev=[x-1 for x in values],
        squares=[x*x for x in values], previous=[x-1 for x in values],
        xs=[x for x in values for _ in range(x)],
        indices=[i for x in values for i in range(x)],
        many=[i for x in values for i in range(x)], few=[9],
        mixed=[[x,x+2] for x in values], step=[x+1 for x in values], sums=[2*x+2 for x in values],
        odds=[("b",3),("b",9)], evens=[("b",2),("a",0)],
        subtotal=[("b",14),("a",0)], size=[("b",3),("a",1)],
    )
    assert cli("check", "--codegen", "--update-lock")["ok"]
    first = None
    for hit in (False, True):
        reply = cli("--locked", "run", "pipeline.tlane", *expected)
        assert cli("status", reply["run_id"]) == reply
        print("Rust ports", len(expected), "leases", reply["leases"], "rows", reply["completed_rows"])
        if hit:
            assert (reply["leases"], reply["completed_rows"]) == (0, 0)
            assert reply["git_sha"] != first["git_sha"]
        else:
            assert reply["leases"] == 1 + 2 + 8, reply
            assert reply["completed_rows"] == 8 + sum(map(len, expected.values())), reply
            first = reply
        ids = {}
        for name, numbers in expected.items():
            keyed = isinstance(numbers[0], tuple)
            fields = "k,value" if keyed else "value"
            rows = cli("sql", f'SELECT _pos, _id, {fields} FROM "pipeline.tlane:{name}" ORDER BY _pos')
            actual = [(r["k"], r["value"]) if keyed else r["value"] for r in rows]
            assert actual == numbers, (name, actual, numbers)
            assert [r["_pos"] for r in rows] == list(range(len(numbers)))
            ids[name] = [r["_id"] for r in rows]
            assert len(set(ids[name])) == len(numbers)
        assert ids["sq"] == ids["prev"] == ids["squares"] == ids["previous"]
        assert ids["mixed"] == ids["step"] == ids["sums"] == ids["sq"]
        assert ids["xs"] == ids["indices"]
        assert ids["subtotal"] == ids["size"]
        if hit:
            assert ids == saved
        else:
            saved = ids


def test_routes(cli, repo):
    """Typed ports preserve record identity and empty parents across vectors."""
    (repo / "pipeline.tlane").write_text("""
type Even { n: int }
type Odd { n: int }
type Event = Even | Odd
type Inline { values: list[int?], label: str, missing: int? }
type Text { n: str }
type Mixed = Even | Inline | Text
from "routes.rs" import choose, sequence, vector, many, shuffled, decode, add, inline, widen, classify
let raw = [3,0,2,1]
let (o: Odd, e: Even) = choose(raw.value)
let (el: Even, ol: Odd) = sequence(raw.value)
let (ev: Even, ov: Odd) = vector(raw.value, @batch<=3)
let (em: Even, om: Odd) = many(raw.value, @batch<=3)
let (ei: Even, oi: Odd) = shuffled(raw.value, @batch<=3)
let signed = decode(o)
let tagged = classify({n:raw.value})
let text = classify({n:"hello"})
let fixed = classify({values:[1,none],label:"v"})
let sums = add((raw.value,raw.value))
let wide = widen(raw.value, 2)
let literals = inline({values:[raw.value,none,7],label:"tag"}, "ok")
""")
    (repo / "routes.rs").write_text("""
mod types;
use types::{Even, Odd, Event, Inline, Mixed};
pub fn classify(event:Mixed)->i64 { match event {
    Mixed::Even(x)=>x.n, Mixed::Inline(x)=>x.values.len() as i64, Mixed::Text(x)=>x.n.len() as i64
} }
pub fn inline(row:Inline, name:&str)->i64 {
    assert_eq!(name,"ok"); assert_eq!(row.label,"tag"); assert!(row.missing.is_none());
    row.values.into_iter().flatten().sum()
}
pub fn choose(n:i64)->Event {
    if n%2==0 { Event::Even(Even{n}) } else { Event::Odd(Odd{n}) }
}
pub fn sequence(n:i64)->Vec<Event> { (0..n).map(|i| choose(n*10+i)).collect() }
pub fn vector(xs:Vec<i64>)->Vec<Event> { xs.into_iter().map(choose).collect() }
pub fn many(xs:Vec<i64>)->Vec<Vec<Event>> { xs.into_iter().map(sequence).collect() }
pub fn shuffled(xs:Vec<i64>)->impl Iterator<Item=(i64,Event)> {
    xs.into_iter().enumerate().rev().flat_map(|(i,x)|sequence(x).into_iter().map(move |v|(i as i64,v)))
}
pub fn decode(event:Event)->i64 { match event { Event::Even(x)=>x.n, Event::Odd(x)=>-x.n } }
pub fn add(pair:(i64,i64))->i64 {pair.0+pair.1}
pub fn widen(x:f64, scale:f64)->f64 {x/scale}
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    expected = dict(e=[0,2], o=[3,1], ev=[0,2], ov=[3,1], signed=[-3,-1], tagged=[3,0,2,1], fixed=[2], text=[5], sums=[6,0,4,2], literals=[10,7,9,8], wide=[1.5,0.,1.,0.5])
    for suffix in "lmi":
        expected["e"+suffix] = [30,32,20,10]
        expected["o"+suffix] = [31,21]
    run = ("--locked","run","pipeline.tlane",*expected)
    assert cli(*run)["status"] == "succeeded"
    for table, wanted in expected.items():
        field = "value" if table in ("signed", "sums", "literals", "wide", "tagged", "fixed", "text") else "n"
        rows = cli("sql", f'SELECT {field} FROM "pipeline.tlane:{table}" ORDER BY _pos')
        assert [row[field] for row in rows] == wanted, (table, rows)
    assert cli(*run)["leases"] == 0
    print("Rust typed alternatives, indexed parents and tuple input passed")


def test_cogroup_routes(cli, repo, stop):
    """Three source domains have independent lengths, including absent middle keys."""
    (repo / "pipeline.tlane").write_text("""
type L { a:int day:int x:int }
type M { b:int date:int y:int }
type R { c:int d:int z:int }
type Credit { magnitude:int }
type Debit { magnitude:int }
type Side = Credit | Debit
from "ledger.rs" import entries, split, route
let left: L = [{a:2,day:7,x:3},{a:1,day:2,x:4},{a:2,day:7,x:7}]
let mid: M = [{b:1,date:2,y:8},{b:1,date:9,y:11}]
let right: R = [{c:2,d:7,z:6},{c:3,d:4,z:5}]
let rate = [9,2]
let (ledger, offsets) = entries(left,mid.y,right,latest(rate.value)
    cogroup by right.c == left.a == mid.b and mid.date == right.d == left.day)
let (charges, payments) = split(left.x, mid.y cogroup by left.a == mid.b)
let (debits: Debit, credits: Credit) = route(ledger.value group by ledger.c)
""")
    (repo / "ledger.rs").write_text("""
mod types;
use types::{L,R,Credit,Debit,Side};
pub fn entries(left:Vec<L>, mid:impl Iterator<Item=i64>, right:Vec<R>, rate:i64)
    ->impl Iterator<Item=(i64,i64)> {
    let extra=right.into_iter().map(|r| r.z);
    left.into_iter().map(|l|l.x).chain(mid.map(|m|-m)).chain(extra)
        .enumerate().map(move |(i,x)|(x*rate,i as i64))
}
pub fn split(l:Vec<i64>, r:Vec<i64>)->(Vec<i64>, Vec<i64>){(l,r)}
pub fn route(rows:impl Iterator<Item=i64>)->impl Iterator<Item=Side>{
    rows.map(|n| if n>0 { Side::Credit(Credit{magnitude:n}) } else { Side::Debit(Debit{magnitude:-n}) })
}
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    targets = ("--locked", "run", "pipeline.tlane", "charges", "payments", "debits", "credits")
    assert cli(*targets)["status"] == "succeeded"

    def rows(name, *fields):
        query = f'SELECT {", ".join(fields)} FROM "pipeline.tlane:{name}" ORDER BY _pos'
        return [tuple(r[f] for f in fields) for r in cli("sql", query)]

    assert rows("ledger", "c", "date", "value") == [
        (2,7,6), (2,7,14), (2,7,12), (1,2,8), (1,2,-16), (1,9,-22), (3,4,10)
    ]
    assert rows("offsets", "value") == [(0,), (1,), (2,), (0,), (1,), (0,), (0,)]
    assert rows("charges", "a", "value") == [(2,3), (2,7), (1,4)]
    assert rows("payments", "a", "value") == [(1,8), (1,11)]
    assert rows("debits", "c", "magnitude") == [(1,16), (1,22)]
    assert rows("credits", "c", "magnitude") == [(2,6), (2,14), (2,12), (1,8), (3,10)]
    stop(repo / ".tensorlane" / "host.sock")
    assert cli(*targets)["leases"] == 0


def test_cargo_worker(cli, repo, stop):
    """Compile a pinned Cargo library and a local dependency under one lease."""
    pkg = repo / "adjust"
    (pkg / "src").mkdir(parents=True)
    (pkg / "scale/src").mkdir(parents=True)
    (pkg / "Cargo.toml").write_text("""
[package]
name = "adjust"
version = "1.0.0"
edition = "2024"
[dependencies]
scale = { path = "scale" }
[workspace]
members = ["scale"]
""")
    (pkg / "scale/Cargo.toml").write_text("""
[package]
name = "scale"
version = "1.1.0"
edition = "2024"
""")
    (pkg / "src/lib.rs").write_text("""
pub fn apply(x: i64) -> i64 {
    assert_eq!(env!("CARGO_PKG_VERSION"),"1.0.0");
    scale::multiply(x)
}
""")
    (repo / "pipeline.tlane").write_text("""
from "adjust/src/lib.rs" import apply
let raw = [2,3]
let adjusted = apply(raw.value)
""")
    for factor in [3,5]:
        (pkg / "scale/src/lib.rs").write_text(f"pub fn multiply(x:i64)->i64 {{ x*{factor} }}")
        assert cli("check", "--codegen", "--update-lock")["ok"]
        cmd = ("--locked", "run", "pipeline.tlane:adjusted")
        assert cli(*cmd)["status"] == "succeeded"
        rows = cli("sql", 'SELECT value FROM "pipeline.tlane:adjusted" ORDER BY _pos')
        assert [row["value"] for row in rows] == [factor*2,factor*3]
        stop(repo / ".tensorlane" / "host.sock")
        assert cli(*cmd)["leases"] == 0

    # Cargo parses every workspace member even for an individual library.
    # A sibling's source must not enter this operation's logical identity.
    (repo / "Cargo.toml").write_text('[workspace]\nresolver="3"\nmembers=["selected","sibling"]\n')
    with (repo / "tl.toml").open("a") as out:
        out.write('\n[rust]\nlockfile="deps.lock"\nprofile="dev"\n')
    for package in ["selected", "sibling"]:
        directory = repo / package
        (directory / "src").mkdir(parents=True)
        (directory / "Cargo.toml").write_text(
            f'[package]\nname="{package}"\nversion="1.0.0"\nedition="2024"\n'
        )
        (directory / "src/lib.rs").write_text("pub fn increment(x:i64)->i64 {x+1}")
    (repo / "pipeline.tlane").write_text("""
from "selected/src/lib.rs" import increment
let raw = [4,6]
let adjusted = increment(raw.value)
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    assert (repo / "deps.lock").is_file() and not (repo / "Cargo.lock").exists()
    assert cli(*cmd)["status"] == "succeeded"
    assert cli("sql", 'SELECT value FROM "pipeline.tlane:adjusted" ORDER BY _pos') == [
        {"value": 5}, {"value": 7},
    ]
    stop(repo / ".tensorlane" / "host.sock")
    (repo / "sibling/src/lib.rs").write_text("pub fn increment(x:i64)->i64 {x+2}")
    assert cli(*cmd)["leases"] == 0

    # Cargo reports compiler errors on stdout: the failure still names the
    # redacted error code and position instead of a bare exit status.
    (repo / "selected/src/lib.rs").write_text("pub fn increment(x:i64)->i64 { y }")
    cli("check", "--codegen", "--update-lock")
    failed = cli(*cmd, code=1)
    assert failed["status"] == "failed" and "E0425 at 1:" in failed["error"], failed
