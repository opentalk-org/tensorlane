"""Kinds of values: files (blobs), NumPy arrays and tensors, dataclasses as structs, and
an external Parquet dataset read at a snapshot (docs/design.md 3.3, 3.7, 8)."""

import os
import pathlib
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import write_deltalake
from pyiceberg.catalog.sql import SqlCatalog

import fieldgraph as fg


@dataclass
class Receipt:
    total: float
    items: int


def receipt(order: dict) -> Receipt:  # a dataclass: a struct column
    return Receipt(total=round(10.0 + int(order["id"][1:]) * 0.5, 2), items=1 + int(order["id"][1:]) % 3)


def invoice(total: float, folder: str) -> pathlib.Path:  # a Path: the file is stored as a blob
    path = pathlib.Path(folder) / f"invoice-{total:.2f}.txt"
    path.write_text(f"total {total:.2f}\n")
    return path


def invoice_size(invoice: pathlib.Path) -> int:  # a blob column arrives as a local Path
    return os.path.getsize(invoice)


def embed(text: str) -> np.ndarray:  # arrays and tensors are native columns
    v = np.zeros(8, dtype=np.float32)
    for w in text.split():
        v[sum(map(ord, w)) % 8] += 1
    return v


def gram(v: np.ndarray) -> np.ndarray:  # a 2-D tensor
    return np.outer(v, v)


def trace(m: np.ndarray) -> float:
    return float(np.trace(m))


def run(p: fg.Project, check, tmp: pathlib.Path, shop) -> None:
    orders = shop.ORD
    orders["receipt"] = fg.op(receipt)(orders)
    (tmp / "invoices").mkdir()
    orders["invoice"] = fg.op(invoice)(
        orders.receipt.total, folder=str(tmp / "invoices")
    )  # .field: a struct field
    orders["invoice_size"] = fg.op(invoice_size)(orders.invoice)
    j = p.run(orders.receipt, orders.invoice, orders.invoice_size).wait()
    assert j.status == "succeeded", j._error
    r = p.sql(
        "SELECT receipt.total AS total, invoice, invoice_size FROM orders WHERE _id = 'o004'"
    ).to_pylist()
    check("dataclass struct, field access in SQL and on a Column", r[0]["total"] == 12.0, r)
    blob = p.get(r[0]["invoice"])
    check("Path values are blobs; p.get(hash) gives a local file", blob.read_text() == "total 12.00\n", blob)
    check("a blob reaches the next op as a Path", r[0]["invoice_size"] == len("total 12.00\n"))
    check("p.get(Column): the values of a column", len(p.get(orders.receipt)) == 60)

    texts = shop.parts
    texts["vector"] = fg.op(embed)(texts.text)
    texts["gram"] = fg.op(gram)(texts.vector)
    texts["trace"] = fg.op(trace)(texts.gram)
    j = p.run(texts.vector, texts.gram, texts.trace).wait()
    assert j.status == "succeeded", j._error
    vectors = p.get(texts.vector)
    grams = p.get(texts.gram)
    check(
        "NumPy arrays and 2-D tensors round-trip with dtype and shape",
        isinstance(vectors[0], np.ndarray) and vectors[0].dtype == np.float32 and grams[0].shape == (8, 8),
        (type(vectors[0]), grams[0].shape),
    )
    [t] = p.sql("SELECT DISTINCT trace FROM sentences WHERE text = 'great book'").to_pylist()
    check("a tensor column feeds the next op", t["trace"] == trace(gram(embed("great book"))), t)

    # External Parquet: a stored view reads it at a snapshot, which is its version.
    d = tmp / "warehouse" / "rates"
    d.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist([{"country": "PL", "vat": 0.23}, {"country": "DE", "vat": 0.19}]),
        d / "0.parquet",
    )
    try:
        p.run(p.view("rates", f'SELECT country AS _id, vat FROM parquet."{d}"')).wait()
    except Exception as e:  # a stored view needs a snapshot; the error names the current one
        snapshot = int(str(e).split("its current snapshot is ")[1].split(";")[0])
    rates = p.view("rates", f'SELECT country AS _id, vat FROM parquet."{d}" FOR VERSION AS OF {snapshot}')
    vat = p.view("vat", "SELECT c._id, c.country, r.vat FROM customers c JOIN rates r ON r._id = c.country")
    j = p.run(rates, vat).wait()
    assert j.status == "succeeded", j._error
    [inputs] = p.sql("SELECT inputs FROM fg.jobs WHERE id = ?", [j.id]).to_pylist()
    check(
        "external Parquet at a snapshot, recorded in fg.jobs.inputs",
        p.sql("SELECT count(*) AS n FROM vat").to_pylist() == [{"n": 8}]
        and any(i["version"] == snapshot for i in inputs["inputs"]),
    )

    # External Delta: the table version is the snapshot.
    lake = str(tmp / "warehouse" / "holidays")
    write_deltalake(lake, pa.Table.from_pylist([{"day": 3, "name": "spring"}]))
    write_deltalake(lake, pa.Table.from_pylist([{"day": 9, "name": "summer"}]), mode="append")
    first = p.view("holidays_v0", f'SELECT name AS _id, day FROM delta."{lake}" FOR VERSION AS OF 0')
    both = p.view("holidays", f'SELECT name AS _id, day FROM delta."{lake}" FOR VERSION AS OF 1')
    assert p.run(first, both).wait().status == "succeeded"
    check(
        "external Delta at two versions",
        p.sql("SELECT count(*) AS n FROM holidays_v0").to_pylist() == [{"n": 1}]
        and p.sql("SELECT count(*) AS n FROM holidays").to_pylist() == [{"n": 2}],
    )

    # External Iceberg, named by its location: the snapshot id is the version.
    catalog = SqlCatalog(
        "tour", uri=f"sqlite:///{tmp / 'iceberg.db'}", warehouse=f"file://{tmp / 'warehouse'}"
    )
    catalog.create_namespace("shop")
    first = pa.Table.from_pylist([{"sku": "p1", "stock": 3}])
    stock = catalog.create_table("shop.stock", schema=first.schema)
    stock.append(first)
    s1 = stock.current_snapshot().snapshot_id
    stock.append(pa.Table.from_pylist([{"sku": "p2", "stock": 0}]))
    v = p.view("stock", f'SELECT sku AS _id, stock FROM iceberg."{stock.location()}" FOR VERSION AS OF {s1}')
    assert p.run(v).wait().status == "succeeded"
    check("external Iceberg at a snapshot", p.sql("SELECT _id FROM stock").to_pylist() == [{"_id": "p1"}])
