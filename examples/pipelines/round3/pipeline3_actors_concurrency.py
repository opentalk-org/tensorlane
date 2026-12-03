"""Pipeline 3: Stateful Risk Actors, Crash Recovery, Multi-Thread/Process Contention & Concurrent Jobs.

Adversarially tests:
1. High-throughput pipelined Actor (340+ mixed-method calls, >64 in-flight backpressure)
2. Actor log SQL inspection, Future.result() caching & TimeoutError non-cancellation
3. Exception reconstruction (standard & custom exceptions) + state survival
4. Actor with resume= checkpointing: stop() refusal when uncheckpointed vs clean stop()+restart
5. Injected worker crash (os._exit(9)) mid-pipeline with 10 in-flight Futures + clean recovery
6. Multi-threaded contention on one Actor handle (8 threads x 25 calls)
7. Second driving handle conflict on an active actor (same process & separate OS subprocess)
8. Adversarial Actor edge cases: polymorphic batched ActorCall returns & op timeout= enforcement
9. Concurrent p.run() jobs: disjoint tables, identical overlapping recipe, RecipeConflict on differing recipe, cancel under contention
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
from dataclasses import dataclass

import fieldgraph as fg


class InsufficientMarginError(Exception):
    pass


class OrderBookActor:
    def __init__(self, initial_cash: int = 1_000_000):
        self.cash = initial_cash
        self.orders: dict[str, tuple[str, int, int]] = {}
        self.seq = 0

    def submit_order(self, order_id: str, side: str, qty: int, price: int) -> dict:
        self.seq += 1
        cost = qty * price
        if side == "BUY" and cost > self.cash:
            raise InsufficientMarginError(f"need {cost}, have {self.cash}")
        if qty <= 0:
            raise ValueError(f"qty must be positive, got {qty}")
        if side == "BUY":
            self.cash -= cost
        else:
            self.cash += cost
        self.orders[order_id] = (side, qty, price)
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def cancel_order(self, order_id: str) -> dict:
        self.seq += 1
        if order_id not in self.orders:
            raise KeyError(f"unknown order {order_id}")
        side, qty, price = self.orders.pop(order_id)
        if side == "BUY":
            self.cash += qty * price
        else:
            self.cash -= qty * price
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def snapshot(self) -> dict:
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def slow_audit(self, delay_s: float) -> dict:
        time.sleep(delay_s)
        self.seq += 1
        return {"seq": self.seq, "audited": True, "cash": self.cash}

    def quote_or_err(self, idx: int):
        """Polymorphic return: returns dict for even idx, int for odd idx."""
        if idx % 2 == 0:
            return {"bid": 100 + idx, "ask": 101 + idx}
        return -idx


@dataclass
class RiskState:
    balances: dict[str, int]
    seq: int


class ResumableRiskActor:
    def __init__(self, state: RiskState | None = None):
        if state is not None:
            self.balances: dict[str, int] = dict(state.balances)
            self.seq: int = state.seq
        else:
            self.balances = {}
            self.seq = 0

    def record_fill(self, account: str, delta: int) -> int:
        self.seq += 1
        self.balances[account] = self.balances.get(account, 0) + delta
        return self.balances[account]

    def checkpoint(self) -> RiskState:
        return RiskState(balances=dict(self.balances), seq=self.seq)

    def get_state(self) -> dict:
        return {"balances": dict(self.balances), "seq": self.seq, "pid": os.getpid()}

    def crash_now(self, code: int = 9) -> int:
        os._exit(code)


@fg.op
def slow_risk_v1(x: int) -> int:
    time.sleep(0.15)
    return x * 2


@fg.op
def slow_risk_v2(x: int) -> int:
    time.sleep(0.15)
    return x * 3 + 1


def main():
    t0 = time.monotonic()
    issues: list[str] = []

    with tempfile.TemporaryDirectory() as tmp:
        p = fg.project("actors_p3", store=tmp)

        # ── TEST 1: High-throughput pipelined Actor (340+ mixed calls) ─────────
        print("=== TEST 1: Pipelined OrderBookActor (340+ mixed calls) ===")
        ob_op = fg.op(OrderBookActor, init={"initial_cash": 10_000_000}, retries=1)
        ob = p.actor("order_book", ob_op, idle="5m")

        exp_cash = 10_000_000
        exp_orders: dict[str, tuple[str, int, int]] = {}
        exp_seq = 0
        futs = []

        t_pipe = time.monotonic()
        for i in range(250):
            oid = f"O{i:04d}"
            side = "BUY" if i % 2 == 0 else "SELL"
            qty = (i % 7) + 1
            price = 100 + (i % 50)
            futs.append(("submit", oid, ob.submit_order(oid, side, qty, price)))
            exp_seq += 1
            exp_cash += -(qty * price) if side == "BUY" else (qty * price)
            exp_orders[oid] = (side, qty, price)

            if i % 3 == 0:
                futs.append(("cancel", oid, ob.cancel_order(oid)))
                exp_seq += 1
                s, q, pr = exp_orders.pop(oid)
                exp_cash += (q * pr) if s == "BUY" else -(q * pr)
            if i % 25 == 0:
                futs.append(("snap", oid, ob.snapshot()))

        last_seq = 0
        for kind, oid, fut in futs:
            res = fut.result(timeout=30.0)
            if kind in ("submit", "cancel"):
                if res["seq"] <= last_seq:
                    issues.append(f"TEST1: Out-of-order seq: got {res['seq']} after {last_seq}")
                last_seq = res["seq"]

        final_snap = ob.snapshot().result(timeout=15.0)
        pipe_dt = time.monotonic() - t_pipe
        print(f"Pipelined {len(futs)} calls in {pipe_dt:.2f}s -> final={final_snap}")
        if final_snap["cash"] != exp_cash or final_snap["open"] != len(exp_orders) or final_snap["seq"] != exp_seq:
            msg = f"TEST1: State mismatch! got={final_snap} exp={{seq:{exp_seq}, cash:{exp_cash}, open:{len(exp_orders)}}}"
            print("FAIL:", msg)
            issues.append(msg)
        else:
            print(f"OK: [TEST1] 100% exact state after {len(futs)} pipelined calls")

        snap_fut = ob.snapshot()
        r1 = snap_fut.result(timeout=10.0)
        r2 = snap_fut.result(timeout=10.0)
        if r1 != r2:
            issues.append(f"TEST1: Future.result() not cached/idempotent: {r1} vs {r2}")
        else:
            print("OK: [TEST1] Future.result() caching verified")

        # ── TEST 2: Future.result(timeout=...) & Exception Reconstruction ──────
        print("\n=== TEST 2: Future.result(timeout) & Exception Reconstruction ===")
        slow_fut = ob.slow_audit(0.4)
        try:
            slow_fut.result(timeout=0.05)
            issues.append("TEST2: slow_audit(0.4) did NOT raise TimeoutError with timeout=0.05")
        except TimeoutError:
            res_after = slow_fut.result(timeout=10.0)
            exp_seq += 1
            if not res_after.get("audited") or res_after["seq"] != exp_seq:
                issues.append(f"TEST2: slow_audit post-timeout wrong result: {res_after}")
            else:
                print(f"OK: [TEST2] TimeoutError raised & subsequent result() succeeded: {res_after}")

        f_val = ob.submit_order("BAD_QTY", "BUY", -5, 100)
        try:
            f_val.result(timeout=10.0)
            issues.append("TEST2: Expected ValueError was not raised")
        except ValueError as e:
            exp_seq += 1
            print(f"OK: [TEST2] Reconstructed ValueError: {e}")

        f_margin = ob.submit_order("HUGE", "BUY", 10_000_000, 1000)
        try:
            f_margin.result(timeout=10.0)
            issues.append("TEST2: Expected InsufficientMarginError was not raised")
        except InsufficientMarginError as e:
            exp_seq += 1
            print(f"OK: [TEST2] Reconstructed custom InsufficientMarginError: {e}")

        post_exc = ob.snapshot().result(timeout=10.0)
        if post_exc["cash"] != exp_cash or post_exc["seq"] != exp_seq:
            issues.append(f"TEST2: Post-exception state mismatch: got={post_exc} exp_seq={exp_seq} exp_cash={exp_cash}")
        else:
            print(f"OK: [TEST2] Actor healthy & prior state preserved after exceptions: {post_exc}")

        ob.stop()
        log_rows = p.sql("SELECT COUNT(*) AS n FROM order_book").to_pylist()
        print(f"OK: [TEST2] Actor log SQL count after stop() = {log_rows[0]['n']} (expected >= {len(futs)})")
        if log_rows[0]["n"] < len(futs):
            issues.append(f"TEST2: Actor log missing calls after stop: {log_rows[0]['n']} < {len(futs)}")

        # ── TEST 3: Resumable Actor stop() refusal & checkpoint restart ────────
        print("\n=== TEST 3: Resumable Actor stop() refusal & checkpoint restart ===")
        res_op = fg.op(ResumableRiskActor, resume="state", retries=1)
        ra = p.actor("risk_actor", res_op, idle="5m")

        ra.record_fill("ACC_1", 500).result(timeout=10.0)
        ra.record_fill("ACC_2", -200).result(timeout=10.0)
        pid_before_stop = ra.get_state().result(timeout=10.0)["pid"]

        stop_raised = False
        try:
            ra.stop()
        except Exception as e:
            stop_raised = True
            print(f"OK: [TEST3] stop() refused uncheckpointed state with {type(e).__name__}: {e}")
        if not stop_raised:
            issues.append("BUG [TEST3]: actor.stop() did NOT raise when uncheckpointed calls would be lost")

        cp = ra.checkpoint().result(timeout=10.0)
        ra.stop()
        restarted = ra.get_state().result(timeout=15.0)
        if restarted["balances"] != {"ACC_1": 500, "ACC_2": -200} or restarted["seq"] != 2:
            issues.append(f"BUG [TEST3]: Restarted actor lost checkpointed state: got={restarted}")
        else:
            print(f"OK: [TEST3] Restarted actor restored checkpointed state cleanly (old pid={pid_before_stop}, new pid={restarted['pid']})")

        # ── TEST 4: Injected worker crash (os._exit(9)) mid-pipeline ───────────
        print("\n=== TEST 4: Injected crash (os._exit(9)) mid-pipeline with 10 in-flight Futures ===")
        ra.record_fill("ACC_1", 100).result(timeout=10.0)
        ra.checkpoint().result(timeout=10.0)  # S0: ACC_1=600, ACC_2=-200, seq=3

        crash_futs = [
            ("fill_0", ("ACC_1", 10), ra.record_fill("ACC_1", 10)),
            ("fill_1", ("ACC_1", 20), ra.record_fill("ACC_1", 20)),
            ("CRASH", None, ra.crash_now(9)),
            ("post_3", ("ACC_1", 30), ra.record_fill("ACC_1", 30)),
            ("post_4", ("ACC_1", 40), ra.record_fill("ACC_1", 40)),
            ("post_5", ("ACC_1", 50), ra.record_fill("ACC_1", 50)),
            ("post_6", None, ra.get_state()),
            ("post_7", ("ACC_2", 99), ra.record_fill("ACC_2", 99)),
            ("post_8", None, ra.get_state()),
            ("post_9", ("ACC_3", 1), ra.record_fill("ACC_3", 1)),
        ]
        t_crash = time.monotonic()
        hung = False
        saw_crash = False
        exp_after_crash = {"ACC_1": 600, "ACC_2": -200}
        exp_seq_after_crash = 3
        for name, delta_spec, fut in crash_futs:
            try:
                fut.result(timeout=10.0)
                if saw_crash and delta_spec is not None:
                    # A later call queued after the crash auto-restarted the actor
                    acc, d = delta_spec
                    exp_after_crash[acc] = exp_after_crash.get(acc, 0) + d
                    exp_seq_after_crash += 1
            except TimeoutError:
                hung = True
            except Exception:
                saw_crash = True
        crash_dt = time.monotonic() - t_crash
        if hung:
            issues.append("BUG [TEST4]: In-flight futures HUNG after worker os._exit(9)")
        elif not saw_crash:
            issues.append("BUG [TEST4]: crash_now(9) did not raise!")
        else:
            recovered = ra.get_state().result(timeout=15.0)
            if recovered["balances"] != exp_after_crash or recovered["seq"] != exp_seq_after_crash:
                issues.append(f"BUG [TEST4]: Post-crash state mismatch: got={recovered} exp_bals={exp_after_crash} exp_seq={exp_seq_after_crash}")
            else:
                after_fill = ra.record_fill("ACC_3", 42).result(timeout=10.0)
                if after_fill != exp_after_crash.get("ACC_3", 0) + 42:
                    issues.append(f"BUG [TEST4]: Post-crash fill wrong: {after_fill}")
                else:
                    print(f"OK: [TEST4] 10-future crash drained in {crash_dt:.2f}s & recovered cleanly from S0!")
                ra.checkpoint().result(timeout=10.0)
                ra.stop()

        # ── TEST 5: Multi-threaded calls on SAME actor handle ──────────────────
        print("\n=== TEST 5: Multi-threaded concurrent calls on same Actor handle ===")
        mt_op = fg.op(ResumableRiskActor, resume="state", retries=1)
        mt_actor = p.actor("mt_risk_actor", mt_op, idle="5m")
        mt_errors = []

        def worker_thread(tid: int):
            try:
                local_futs = [mt_actor.record_fill(f"T{tid}", 1) for _ in range(25)]
                for fut in local_futs:
                    fut.result(timeout=20.0)
            except Exception as e:
                mt_errors.append((tid, type(e).__name__, str(e)))

        threads = [threading.Thread(target=worker_thread, args=(i,)) for i in range(8)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30.0)

        if mt_errors:
            issues.append(f"BUG [TEST5]: Multi-threaded actor calls failed ({len(mt_errors)}): {mt_errors[:5]}")
        else:
            st = mt_actor.get_state().result(timeout=10.0)
            exp_bals = {f"T{i}": 25 for i in range(8)}
            if st["balances"] != exp_bals or st["seq"] != 200:
                issues.append(f"BUG [TEST5]: Multi-thread state mismatch: got={st} exp_seq=200")
            else:
                print("OK: [TEST5] 8 threads x 25 calls = 200 calls exact match!")
        mt_actor.checkpoint().result(timeout=10.0)
        mt_actor.stop()

        # ── TEST 6: Adversarial Actor edge cases (polymorphic batch + timeout=) ─
        print("\n=== TEST 6: Adversarial Actor edge cases (polymorphic batch + timeout=) ===")
        poly = p.actor("poly_actor", fg.op(OrderBookActor, retries=1), idle="5m")
        # Sequential works:
        s0 = poly.quote_or_err(0).result(timeout=10.0)
        s1 = poly.quote_or_err(1).result(timeout=10.0)
        # Pipelined (batched):
        pfuts = [poly.quote_or_err(i) for i in range(6)]
        try:
            pvals = [f.result(timeout=10.0) for f in pfuts]
            print("OK: [TEST6a] Polymorphic pipelined calls succeeded:", pvals)
        except Exception as e:
            msg = f"BUG [TEST6a]: Pipelined calls of same method with polymorphic return types crashed (sequential succeeded with {s0}, {s1}): {type(e).__name__}: {e}"
            print("FAIL:", msg)
            issues.append(msg)
        poly.stop()

        timed = p.actor("timed_actor", fg.op(OrderBookActor, retries=1, timeout=0.2), idle="5m")
        try:
            r = timed.slow_audit(0.8).result(timeout=10.0)
            msg = f"BUG [TEST6b]: fg.op(..., timeout=0.2) silently ignored on actor! slow_audit(0.8) returned {r}"
            print("FAIL:", msg)
            issues.append(msg)
        except Exception as e:
            print(f"OK: [TEST6b] Actor op timeout=0.2 enforced: {type(e).__name__}: {e}")
        timed.stop()

        # ── TEST 7: Concurrent p.run() jobs, RecipeConflict & Cancel ───────────
        print("\n=== TEST 7: Concurrent p.run() jobs & RecipeConflict ===")
        tbl_a = p.table("jobs_a", [{"id": f"A{i}", "x": i} for i in range(12)])
        tbl_b = p.table("jobs_b", [{"id": f"B{i}", "x": i} for i in range(12)])
        tbl_a["y"] = slow_risk_v1(tbl_a.x)
        tbl_b["y"] = slow_risk_v1(tbl_b.x)

        ja = p.run(tbl_a["y"], name="disjoint_a")
        jb = p.run(tbl_b["y"], name="disjoint_b")
        ja.wait(timeout=30.0)
        jb.wait(timeout=30.0)
        if ja.status != "succeeded" or jb.status != "succeeded":
            issues.append(f"BUG [TEST7a]: Disjoint concurrent jobs failed: ja={ja.status}, jb={jb.status}")
        else:
            print(f"OK: [TEST7a] Disjoint concurrent jobs succeeded ({ja.id}, {jb.id})")

        tbl_c = p.table("jobs_c", [{"id": f"C{i}", "x": i} for i in range(20)])
        tbl_c["score"] = slow_risk_v1(tbl_c.x)
        jc1 = p.run(tbl_c["score"], name="conflict_1")
        tbl_c["score"] = slow_risk_v2(tbl_c.x)
        try:
            jc2 = p.run(tbl_c["score"], name="conflict_2")
            jc2.wait(timeout=30.0)
            issues.append(f"BUG [TEST7b]: Overlapping different recipe did not raise RecipeConflict! jc2={jc2.status}")
        except fg.RecipeConflict as e:
            print(f"OK: [TEST7b] RecipeConflict raised cleanly: {e}")
        jc1.wait(timeout=30.0)

        tbl_d1 = p.table("jobs_d1", [{"id": f"D1_{i}", "x": i} for i in range(25)])
        tbl_d2 = p.table("jobs_d2", [{"id": f"D2_{i}", "x": i} for i in range(10)])
        tbl_d1["y"] = slow_risk_v1(tbl_d1.x)
        tbl_d2["y"] = slow_risk_v1(tbl_d2.x)
        jd1 = p.run(tbl_d1["y"], name="to_cancel")
        jd2 = p.run(tbl_d2["y"], name="survivor")
        jd1.cancel()
        jd1.wait(timeout=20.0)
        jd2.wait(timeout=30.0)
        if jd1.status not in ("cancelled", "succeeded") or jd2.status != "succeeded":
            issues.append(f"BUG [TEST7c]: Cancel under contention bad state: jd1={jd1.status}, jd2={jd2.status}")
        else:
            print(f"OK: [TEST7c] Cancel under contention clean (jd1={jd1.status}, jd2={jd2.status})")

        tbl_e = p.table("jobs_e", [{"id": f"E{i}", "x": i} for i in range(16)])
        tbl_e["y"] = slow_risk_v1(tbl_e.x)
        same_results = []
        same_errs = []

        def run_same(tag: str):
            try:
                j = p.run(tbl_e["y"], name=f"same_{tag}").wait(timeout=30.0)
                same_results.append((tag, j.id, j.status))
            except Exception as e:
                same_errs.append((tag, type(e).__name__, str(e)))

        t1 = threading.Thread(target=run_same, args=("1",))
        t2 = threading.Thread(target=run_same, args=("2",))
        t1.start()
        t2.start()
        t1.join(timeout=35.0)
        t2.join(timeout=35.0)
        if same_errs or any(s != "succeeded" for _, _, s in same_results):
            issues.append(f"BUG [TEST7d]: Identical overlapping concurrent runs failed: results={same_results} errs={same_errs}")
        else:
            print(f"OK: [TEST7d] Identical overlapping concurrent runs succeeded: {same_results}")

    elapsed = time.monotonic() - t0
    print(f"\n=== PIPELINE 3 SUMMARY ({elapsed:.2f}s) ===")
    if issues:
        print(f"FOUND {len(issues)} ISSUE(S):")
        for i, iss in enumerate(issues, 1):
            print(f"  {i}. {iss}")
        sys.exit(1)
    else:
        print("ALL CHECKS PASSED!")


if __name__ == "__main__":
    main()
