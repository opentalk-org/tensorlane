"""Pipeline 2: Live follow=True Streaming Clearing & Real-Time Risk Engine.

Adversarially tests live follow=True execution under concurrent append, update, and delete waves:
- Phase 0: 1->N expansion under follow=True (both direct and downstream of 1->1 computed column)
- Phase 1: Full live follow=True clearing DAG over live_orders + risk_limits:
  - 1->1 batched computed column (Batch(max_items=4))
  - by="account" stateful stream with resume= checkpointing
  - Stored LEFT JOIN view (live_orders LEFT JOIN risk_limits)
  - Stored GROUP BY aggregate view over live editable table (live_orders)
  - Concurrent waves of append, update, and delete while follow=True runs
  - Lookup table (risk_limits) mutation during follow=True
  - Clean job.cancel() + job.wait() + zero lost/double-counted transactions
  - Post-cancel edits + finite catch-up p.run()
"""

from __future__ import annotations

import sys
import tempfile
import time
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass

import fieldgraph as fg


@dataclass
class PositionCheckpoint:
    account: str
    net_qty: int
    net_cash_cents: int
    orders_seen: int


def compute_fees_batch(qty: list[int], price_cents: list[int]) -> list[int]:
    return [(q * p * 10) // 10_000 for q, p in zip(qty, price_cents)]


compute_fees = fg.op(compute_fees_batch, batch=fg.Batch(max_items=4, max_wait_ms=10))


@fg.op
def expand_fills(
    id: str,
    account: str,
    side: str,
    qty: int,
    price_cents: int,
    fee_cents: int,
):
    notional = qty * price_cents
    cash_delta = -(notional + fee_cents) if side == "BUY" else (notional - fee_cents)
    qty_delta = qty if side == "BUY" else -qty
    yield {"id": f"{id}:cash", "order_id": id, "account": account, "leg": "CASH", "qty_delta": 0, "cash_delta": cash_delta}
    yield {"id": f"{id}:pos", "order_id": id, "account": account, "leg": "POS", "qty_delta": qty_delta, "cash_delta": 0}


def _track_positions(
    orders: Iterator[dict],
    state: PositionCheckpoint | None = None,
):
    net_qty = state.net_qty if state is not None else 0
    net_cash = state.net_cash_cents if state is not None else 0
    seen = state.orders_seen if state is not None else 0
    for o in orders:
        acc = o["account"]
        qty = int(o["qty"])
        price = int(o["price_cents"])
        fee = (qty * price * 10) // 10_000
        notional = qty * price
        if o["side"] == "BUY":
            net_qty += qty
            net_cash -= notional + fee
        else:
            net_qty -= qty
            net_cash += notional - fee
        seen += 1
        yield {
            "id": f"{acc}#{seen}",
            "account": acc,
            "net_qty": net_qty,
            "net_cash_cents": net_cash,
            "orders_seen": seen,
        }
        yield PositionCheckpoint(
            account=acc,
            net_qty=net_qty,
            net_cash_cents=net_cash,
            orders_seen=seen,
        )


track_positions = fg.op(_track_positions, by="account", resume="state")


def wait_until(desc: str, pred, timeout: float = 15.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            val = pred()
            if val:
                return val
        except Exception as e:
            last_err = e
        time.sleep(interval)
    raise TimeoutError(f"Timed out waiting for: {desc} (last_err={last_err})")


class LiveOracle:
    def __init__(self, orders: list[dict], limits: list[dict]):
        self.orders = {r["id"]: dict(r) for r in orders}
        self.limits = {r["id"]: dict(r) for r in limits}

    def fee(self, o: dict) -> int:
        return (o["qty"] * o["price_cents"] * 10) // 10_000

    def orders_with_fees(self) -> dict[str, dict]:
        return {
            oid: {"_id": oid, "account": o["account"], "qty": o["qty"], "fee_cents": self.fee(o)}
            for oid, o in self.orders.items()
        }

    def enriched_orders(self) -> dict[str, dict]:
        out = {}
        for oid, o in self.orders.items():
            lim = self.limits.get(o["account"])
            out[oid] = {
                "_id": oid,
                "account": o["account"],
                "side": o["side"],
                "qty": o["qty"],
                "price_cents": o["price_cents"],
                "max_pos": lim["max_pos"] if lim else None,
            }
        return out

    def final_account_positions(self) -> dict[str, dict]:
        by_acc = defaultdict(lambda: {"net_qty": 0, "net_cash_cents": 0, "orders_seen": 0})
        for o in self.orders.values():
            a = by_acc[o["account"]]
            fee = self.fee(o)
            notional = o["qty"] * o["price_cents"]
            if o["side"] == "BUY":
                a["net_qty"] += o["qty"]
                a["net_cash_cents"] -= notional + fee
            else:
                a["net_qty"] -= o["qty"]
                a["net_cash_cents"] += notional - fee
            a["orders_seen"] += 1
        return dict(by_acc)

    def order_totals(self) -> dict[str, dict]:
        by_acc = defaultdict(lambda: {"total_qty": 0, "order_count": 0})
        for o in self.orders.values():
            by_acc[o["account"]]["total_qty"] += o["qty"]
            by_acc[o["account"]]["order_count"] += 1
        return {
            acc: {"_id": acc, "account": acc, "total_qty": v["total_qty"], "order_count": v["order_count"]}
            for acc, v in by_acc.items()
        }


def check_map(label: str, actual_rows: list[dict], expected: dict[str, dict], issues: list[str]):
    actual = {}
    dups = []
    for r in actual_rows:
        k = r["_id"]
        if k in actual:
            dups.append(k)
        actual[k] = r
    if dups:
        msg = f"[{label}] DUPLICATE _id: {dups[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return False
    missing = set(expected) - set(actual)
    extra = set(actual) - set(expected)
    if missing or extra:
        msg = f"[{label}] Key mismatch: missing={sorted(missing)[:5]} extra={sorted(extra)[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return False
    bad = []
    for k, exp in expected.items():
        act = actual[k]
        for col, ev in exp.items():
            if act.get(col) != ev:
                bad.append((k, col, ev, act.get(col)))
    if bad:
        msg = f"[{label}] Value mismatches ({len(bad)}): {bad[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return False
    print(f"OK: [{label}] exact match ({len(actual)} rows)")
    return True


def check_positions(label: str, p: fg.Project, oracle: LiveOracle, issues: list[str]):
    rows = p.sql("SELECT _id, account, net_qty, net_cash_cents, orders_seen FROM account_positions").to_pylist()
    seen_ids = set()
    dups = []
    latest_by_acc = {}
    for r in rows:
        if r["_id"] in seen_ids:
            dups.append(r["_id"])
        seen_ids.add(r["_id"])
        acc = r["account"]
        if acc not in latest_by_acc or r["orders_seen"] > latest_by_acc[acc]["orders_seen"]:
            latest_by_acc[acc] = r
    if dups:
        msg = f"[{label}:account_positions] DUPLICATE _id: {dups[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return
    exp = oracle.final_account_positions()
    missing = set(exp) - set(latest_by_acc)
    extra = set(latest_by_acc) - set(exp)
    if missing or extra:
        msg = f"[{label}:account_positions] Account mismatch: missing={missing} extra={extra}"
        print("FAIL:", msg)
        issues.append(msg)
        return
    bad = []
    for acc, ev in exp.items():
        act = latest_by_acc[acc]
        for col in ("net_qty", "net_cash_cents", "orders_seen"):
            if act[col] != ev[col]:
                bad.append((acc, col, ev[col], act[col]))
    if bad:
        msg = f"[{label}:account_positions] Mismatches: {bad}"
        print("FAIL:", msg)
        issues.append(msg)
    else:
        print(f"OK: [{label}:account_positions] exact match ({len(latest_by_acc)} accounts, {len(rows)} snapshots)")


def main():
    t0 = time.monotonic()
    issues: list[str] = []

    # ── Phase 0: Verify 1->N expansion under follow=True ───────────────────────
    print("=== PHASE 0: 1->N expansion under follow=True ===")
    with tempfile.TemporaryDirectory() as tmp0:
        p0 = fg.project("live_1ton_p2", store=tmp0)
        o0 = p0.table(
            "orders",
            [
                {"id": "O01", "account": "A1", "side": "BUY", "qty": 10, "price_cents": 1000},
                {"id": "O02", "account": "A2", "side": "SELL", "qty": 20, "price_cents": 2000},
            ],
        )
        o0["fee_cents"] = compute_fees(o0.qty, o0.price_cents)
        f0 = p0.table("fills", expand_fills(o0.id, o0.account, o0.side, o0.qty, o0.price_cents, o0["fee_cents"]))
        j0 = p0.run(o0["fee_cents"], f0, follow=True, name="test_1ton_follow")
        try:
            wait_until("1->N follow rows", lambda: len(p0.sql("SELECT * FROM fills").to_pylist()) == 4, timeout=6.0)
            print("OK: [PHASE0] 1->N under follow=True committed 4 rows")
        except TimeoutError:
            prog = j0.progress().to_pylist()
            cnt = len(p0.sql("SELECT * FROM fills").to_pylist())
            msg = f"BUG [PHASE0]: 1->N expansion under follow=True committed {cnt}/4 rows (progress={prog})"
            print("FAIL:", msg)
            issues.append(msg)
        j0.cancel()
        j0.wait(timeout=10.0)

    # ── Phase 1: Live follow=True clearing engine (1->1, by=/resume=, LEFT JOIN, GROUP BY) ──
    print("\n=== PHASE 1: Live follow=True clearing engine ===")
    with tempfile.TemporaryDirectory() as tmp:
        p = fg.project("live_clearing_p2", store=tmp)

        init_orders = [
            {"id": "O01", "account": "ACC_1", "side": "BUY", "qty": 100, "price_cents": 5000},
            {"id": "O02", "account": "ACC_2", "side": "SELL", "qty": 50, "price_cents": 8000},
            {"id": "O03", "account": "ACC_1", "side": "SELL", "qty": 40, "price_cents": 5200},
            {"id": "O04", "account": "ACC_3", "side": "BUY", "qty": 200, "price_cents": 2500},
        ]
        init_limits = [
            {"id": "ACC_1", "max_pos": 500},
            {"id": "ACC_2", "max_pos": 300},
            {"id": "ACC_3", "max_pos": 1000},
        ]

        live_orders = p.table("live_orders", init_orders)
        risk_limits = p.table("risk_limits", init_limits)
        oracle = LiveOracle(init_orders, init_limits)

        live_orders["fee_cents"] = compute_fees(live_orders.qty, live_orders.price_cents)
        account_positions = p.table("account_positions", track_positions(live_orders))

        enriched_orders = p.view(
            "enriched_orders",
            """
            SELECT
                o._id,
                o.account,
                o.side,
                o.qty,
                o.price_cents,
                r.max_pos
            FROM live_orders o
            LEFT JOIN risk_limits r ON o.account = r._id
            """,
            store=True,
        )

        order_totals = p.view(
            "order_totals",
            """
            SELECT
                account AS _id,
                account,
                SUM(qty) AS total_qty,
                COUNT(*) AS order_count
            FROM live_orders
            GROUP BY account
            """,
            store=True,
        )

        job = p.run(
            live_orders["fee_cents"],
            account_positions,
            enriched_orders,
            order_totals,
            follow=True,
            name="live_engine",
        )
        print(f"Started follow job={job.id} status={job.status}")

        def wait_all_converged(label: str, timeout: float = 12.0):
            exp_fees = oracle.orders_with_fees()
            exp_enr = oracle.enriched_orders()
            exp_pos = oracle.final_account_positions()
            exp_tot = oracle.order_totals()

            def _check():
                if job.status in ("failed", "cancelled", "succeeded"):
                    raise RuntimeError(f"follow job terminated unexpectedly: status={job.status}")
                o_rows = p.sql("SELECT _id, account, qty, fee_cents FROM live_orders").to_pylist()
                if len(o_rows) != len(exp_fees):
                    return False
                o_map = {r["_id"]: r for r in o_rows}
                for oid, ev in exp_fees.items():
                    if oid not in o_map or o_map[oid]["fee_cents"] != ev["fee_cents"]:
                        return False

                e_rows = p.sql("SELECT _id, account, side, qty, price_cents, max_pos FROM enriched_orders").to_pylist()
                if len(e_rows) != len(exp_enr):
                    return False
                e_map = {r["_id"]: r for r in e_rows}
                for oid, ev in exp_enr.items():
                    if oid not in e_map or e_map[oid]["max_pos"] != ev["max_pos"] or e_map[oid]["qty"] != ev["qty"]:
                        return False

                t_rows = p.sql("SELECT _id, total_qty, order_count FROM order_totals").to_pylist()
                if len(t_rows) != len(exp_tot):
                    return False
                t_map = {r["_id"]: r for r in t_rows}
                for acc, ev in exp_tot.items():
                    if acc not in t_map or t_map[acc]["total_qty"] != ev["total_qty"] or t_map[acc]["order_count"] != ev["order_count"]:
                        return False

                pos_rows = p.sql("SELECT account, net_qty, net_cash_cents, orders_seen FROM account_positions").to_pylist()
                latest = {}
                for r in pos_rows:
                    a = r["account"]
                    if a not in latest or r["orders_seen"] > latest[a]["orders_seen"]:
                        latest[a] = r
                if set(latest) != set(exp_pos):
                    return False
                for acc, ev in exp_pos.items():
                    if (
                        latest[acc]["net_qty"] != ev["net_qty"]
                        or latest[acc]["net_cash_cents"] != ev["net_cash_cents"]
                        or latest[acc]["orders_seen"] != ev["orders_seen"]
                    ):
                        return False
                return True

            try:
                wait_until(f"{label} convergence", _check, timeout=timeout)
                print(f"Converged: {label}")
            except Exception as e:
                print(f"CONVERGENCE FAILURE [{label}]: {e}")
                issues.append(f"Convergence failed at {label}: {e}")
                check_map(f"{label}:live_orders_fees", p.sql("SELECT _id, account, qty, fee_cents FROM live_orders").to_pylist(), exp_fees, issues)
                check_map(f"{label}:enriched_orders", p.sql("SELECT * FROM enriched_orders").to_pylist(), exp_enr, issues)
                check_map(f"{label}:order_totals", p.sql("SELECT * FROM order_totals").to_pylist(), exp_tot, issues)
                try:
                    check_positions(label, p, oracle, issues)
                except Exception as pe:
                    issues.append(f"[{label}:account_positions] SQL error: {pe}")
                    print(f"FAIL [{label}:account_positions]: {pe}")
                return False

            check_map(f"{label}:live_orders_fees", p.sql("SELECT _id, account, qty, fee_cents FROM live_orders").to_pylist(), exp_fees, issues)
            check_map(f"{label}:enriched_orders", p.sql("SELECT * FROM enriched_orders").to_pylist(), exp_enr, issues)
            check_map(f"{label}:order_totals", p.sql("SELECT * FROM order_totals").to_pylist(), exp_tot, issues)
            check_positions(label, p, oracle, issues)
            return True

        wait_all_converged("WAVE_INIT")

        # === WAVE A: Rapid append burst ===
        print("\n=== WAVE A: Rapid append bursts ===")
        for batch_idx in range(5):
            batch = [
                {
                    "id": f"OA_{batch_idx}_{k}",
                    "account": f"ACC_{(k % 3) + 1}",
                    "side": "BUY" if (batch_idx + k) % 2 == 0 else "SELL",
                    "qty": 10 * (batch_idx + 1) + k,
                    "price_cents": 4000 + 100 * k,
                }
                for k in range(4)
            ]
            live_orders.append(batch)
            for o in batch:
                oracle.orders[o["id"]] = dict(o)
        wait_all_converged("WAVE_A_APPEND_BURST")

        # === WAVE B: Concurrent update + delete + append ===
        print("\n=== WAVE B: Update + Delete + Append ===")
        live_orders.update("O01", qty=250, price_cents=5500)
        oracle.orders["O01"]["qty"] = 250
        oracle.orders["O01"]["price_cents"] = 5500

        live_orders.delete("O02")
        del oracle.orders["O02"]

        live_orders.delete("OA_0_0")
        del oracle.orders["OA_0_0"]

        new_o = [
            {"id": "OB_1", "account": "ACC_2", "side": "BUY", "qty": 75, "price_cents": 7000},
            {"id": "OB_2", "account": "ACC_4", "side": "SELL", "qty": 60, "price_cents": 3000},
        ]
        live_orders.append(new_o)
        for o in new_o:
            oracle.orders[o["id"]] = dict(o)

        wait_all_converged("WAVE_B_UPDATE_DELETE_APPEND", timeout=12.0)

        # === WAVE C: Mutate RHS lookup table (risk_limits) during follow=True ===
        print("\n=== WAVE C: Mutate risk_limits during follow=True ===")
        risk_limits.update("ACC_1", max_pos=9999)
        oracle.limits["ACC_1"]["max_pos"] = 9999
        risk_limits.append([{"id": "ACC_4", "max_pos": 777}])
        oracle.limits["ACC_4"] = {"id": "ACC_4", "max_pos": 777}
        wait_all_converged("WAVE_C_RISK_LIMITS_EDIT", timeout=12.0)

        # === WAVE D: Cancel follow=True job cleanly ===
        print("\n=== WAVE D: Cancel follow=True job ===")
        t_cancel = time.monotonic()
        job.cancel()
        job.wait(timeout=15.0)
        cancel_dt = time.monotonic() - t_cancel
        print(f"After cancel+wait: status={job.status} ({cancel_dt:.2f}s)")
        if job.status != "cancelled":
            issues.append(f"BUG: follow job cancel did not reach 'cancelled': status={job.status}")

        # === WAVE E: Post-cancel edits + finite catch-up run ===
        print("\n=== WAVE E: Post-cancel edits + finite catch-up run ===")
        live_orders.append([{"id": "OE_1", "account": "ACC_1", "side": "BUY", "qty": 33, "price_cents": 6000}])
        oracle.orders["OE_1"] = {"id": "OE_1", "account": "ACC_1", "side": "BUY", "qty": 33, "price_cents": 6000}
        live_orders.delete("O03")
        del oracle.orders["O03"]

        j_catchup = p.run(
            live_orders["fee_cents"],
            account_positions,
            enriched_orders,
            order_totals,
            name="catchup_finite",
        ).wait()
        print(f"Catch-up job={j_catchup.id} status={j_catchup.status}")
        if j_catchup.status != "succeeded":
            errs = p.sql(f"SELECT * FROM fg.errors WHERE job = '{j_catchup.id}'").to_pylist()
            issues.append(f"Catch-up job failed: status={j_catchup.status} errors={errs}")
        check_map("WAVE_E:live_orders_fees", p.sql("SELECT _id, account, qty, fee_cents FROM live_orders").to_pylist(), oracle.orders_with_fees(), issues)
        check_map("WAVE_E:enriched_orders", p.sql("SELECT * FROM enriched_orders").to_pylist(), oracle.enriched_orders(), issues)
        check_map("WAVE_E:order_totals", p.sql("SELECT * FROM order_totals").to_pylist(), oracle.order_totals(), issues)
        try:
            check_positions("WAVE_E", p, oracle, issues)
        except Exception as pe:
            issues.append(f"[WAVE_E:account_positions] SQL error: {pe}")

    elapsed = time.monotonic() - t0
    print(f"\n=== PIPELINE 2 SUMMARY ({elapsed:.2f}s) ===")
    if issues:
        print(f"FOUND {len(issues)} ISSUE(S):")
        for i, iss in enumerate(issues, 1):
            print(f"  {i}. {iss}")
        sys.exit(1)
    else:
        print("ALL CHECKS PASSED!")


if __name__ == "__main__":
    main()
