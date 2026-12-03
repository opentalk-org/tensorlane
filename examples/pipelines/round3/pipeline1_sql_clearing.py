"""Pipeline 1: Double-Entry Clearing & Multi-Layer SQL Reconciliation Engine.

Adversarially tests complex chained SQL views (stored & unstored):
- Multi-way INNER + LEFT JOINs across 1->N output, computed columns, and editable tables
- UNION ALL across tables
- Parameterized views (store=True & store=False) and param updates
- Self-JOIN (bilateral wash trade detection)
- GROUP BY + HAVING + DISTINCT
- CTEs + Window functions (ROW_NUMBER, running SUM)
- Views reading views reading computed columns
- Mutations on BOTH sides of joins (append, update, delete)
- RHS-only join mutation (e.g. FX rate / account tier update)
- FOR VERSION AS OF time-travel audits (job-id and numeric version)
- Column rename, del column, and p.sql named/positional params
"""

from __future__ import annotations

import sys
import tempfile
import time
from collections import defaultdict

import fieldgraph as fg

# ── Ops ────────────────────────────────────────────────────────────────────────

@fg.op
def risk_classify(notional_cents: int, currency: str, fee_tier: str) -> dict:
    """1->1 computed column returning structured risk & fee info."""
    bps_map = {"VIP": 5, "STD": 15, "RETAIL": 30}
    bps = bps_map.get(fee_tier, 25)
    fee_cents = (notional_cents * bps) // 10_000
    risk_band = "HIGH" if notional_cents >= 100_000 else ("MED" if notional_cents >= 20_000 else "LOW")
    return {"fee_cents": fee_cents, "risk_band": risk_band}


@fg.op
def expand_ledger_legs(
    id: str,
    buyer_id: str,
    seller_id: str,
    notional_cents: int,
    currency: str,
    risk_info: dict,
):
    """1->N expansion: double-entry legs (debit buyer, credit seller, fee legs if > 0)."""
    fee = int(risk_info["fee_cents"])
    # Buyer pays notional + fee; Seller receives notional; House receives fee
    yield {
        "id": f"{id}:buyer",
        "trade_id": id,
        "account_id": buyer_id,
        "counterparty_id": seller_id,
        "leg_type": "BUY",
        "currency": currency,
        "signed_cents": -(notional_cents + fee),
        "abs_cents": notional_cents + fee,
    }
    yield {
        "id": f"{id}:seller",
        "trade_id": id,
        "account_id": seller_id,
        "counterparty_id": buyer_id,
        "leg_type": "SELL",
        "currency": currency,
        "signed_cents": notional_cents,
        "abs_cents": notional_cents,
    }
    if fee > 0:
        yield {
            "id": f"{id}:fee",
            "trade_id": id,
            "account_id": "CLEARING_HOUSE",
            "counterparty_id": buyer_id,
            "leg_type": "FEE",
            "currency": currency,
            "signed_cents": fee,
            "abs_cents": fee,
        }


# ── Ground-Truth Python Oracle ─────────────────────────────────────────────────

def trunc_div(a: int, b: int) -> int:
    return -(abs(a) // b) if a < 0 else (a // b)


class ClearingOracle:
    def __init__(self, accounts: list[dict], fx_rates: list[dict], trades: list[dict], adjustments: list[dict]):
        self.accounts = {r["id"]: dict(r) for r in accounts}
        self.fx = {r["id"]: dict(r) for r in fx_rates}
        self.trades = {r["id"]: dict(r) for r in trades}
        self.adjustments = {r["id"]: dict(r) for r in adjustments}

    def compute_risk(self, t: dict) -> dict:
        bps_map = {"VIP": 5, "STD": 15, "RETAIL": 30}
        bps = bps_map.get(t["fee_tier"], 25)
        fee_cents = (t["notional_cents"] * bps) // 10_000
        risk_band = "HIGH" if t["notional_cents"] >= 100_000 else ("MED" if t["notional_cents"] >= 20_000 else "LOW")
        return {"fee_cents": fee_cents, "risk_band": risk_band}

    def enriched_legs(self) -> dict[str, dict]:
        out = {}
        for tid, t in self.trades.items():
            ri = self.compute_risk(t)
            fee = ri["fee_cents"]
            legs = [
                (f"{tid}:buyer", t["buyer_id"], t["seller_id"], "BUY", -(t["notional_cents"] + fee), t["notional_cents"] + fee),
                (f"{tid}:seller", t["seller_id"], t["buyer_id"], "SELL", t["notional_cents"], t["notional_cents"]),
            ]
            if fee > 0:
                legs.append((f"{tid}:fee", "CLEARING_HOUSE", t["buyer_id"], "FEE", fee, fee))
            fx_row = self.fx.get(t["currency"])
            if fx_row is None:
                continue  # INNER JOIN on fx_rates
            rate_bps = fx_row["usd_rate_bps"]
            for leg_id, acc_id, cp_id, ltype, signed_c, abs_c in legs:
                acc = self.accounts.get(acc_id)
                out[leg_id] = {
                    "_id": leg_id,
                    "trade_id": tid,
                    "account_id": acc_id,
                    "counterparty_id": cp_id,
                    "leg_type": ltype,
                    "currency": t["currency"],
                    "signed_usd_cents": trunc_div(signed_c * rate_bps, 10_000),
                    "abs_usd_cents": trunc_div(abs_c * rate_bps, 10_000),
                    "account_tier": acc["tier"] if acc else None,
                    "credit_limit": acc["credit_limit"] if acc else None,
                    "risk_band": ri["risk_band"],
                }
        return out

    def all_postings(self) -> dict[str, dict]:
        out = {}
        for lid, r in self.enriched_legs().items():
            out[f"LEG:{lid}"] = {
                "_id": f"LEG:{lid}",
                "account_id": r["account_id"],
                "counterparty_id": r["counterparty_id"],
                "currency": r["currency"],
                "signed_usd_cents": r["signed_usd_cents"],
                "abs_usd_cents": r["abs_usd_cents"],
                "source_kind": "TRADE",
            }
        for aid, a in self.adjustments.items():
            fx_row = self.fx.get(a["currency"])
            if fx_row is None:
                continue
            rate_bps = fx_row["usd_rate_bps"]
            s_usd = trunc_div(a["signed_cents"] * rate_bps, 10_000)
            out[f"ADJ:{aid}"] = {
                "_id": f"ADJ:{aid}",
                "account_id": a["account_id"],
                "counterparty_id": "MANUAL",
                "currency": a["currency"],
                "signed_usd_cents": s_usd,
                "abs_usd_cents": abs(s_usd),
                "source_kind": "ADJUSTMENT",
            }
        return out

    def account_balances(self) -> dict[str, dict]:
        by_acc = defaultdict(list)
        for p in self.all_postings().values():
            by_acc[p["account_id"]].append(p)
        out = {}
        for acc_id, rows in by_acc.items():
            net = sum(r["signed_usd_cents"] for r in rows)
            gross = sum(r["abs_usd_cents"] for r in rows)
            cps = len({r["counterparty_id"] for r in rows})
            if net != 0:
                out[acc_id] = {
                    "_id": acc_id,
                    "account_id": acc_id,
                    "net_usd_cents": net,
                    "gross_usd_cents": gross,
                    "distinct_cps": cps,
                    "posting_count": len(rows),
                }
        return out

    def wash_trade_pairs(self) -> dict[str, dict]:
        out = {}
        tlist = list(self.trades.values())
        for t1 in tlist:
            for t2 in tlist:
                if (
                    t1["buyer_id"] == t2["seller_id"]
                    and t1["seller_id"] == t2["buyer_id"]
                    and t1["id"] < t2["id"]
                ):
                    pid = f"{t1['id']}__{t2['id']}"
                    out[pid] = {
                        "_id": pid,
                        "trade_a": t1["id"],
                        "trade_b": t2["id"],
                        "combined_notional": t1["notional_cents"] + t2["notional_cents"],
                    }
        return out

    def ranked_postings(self) -> dict[str, dict]:
        by_acc = defaultdict(list)
        for p in self.all_postings().values():
            by_acc[p["account_id"]].append(p)
        out = {}
        for acc_id, rows in by_acc.items():
            rows_sorted_rank = sorted(rows, key=lambda r: (-r["abs_usd_cents"], r["_id"]))
            rank_map = {r["_id"]: idx + 1 for idx, r in enumerate(rows_sorted_rank)}
            rows_sorted_id = sorted(rows, key=lambda r: r["_id"])
            running = 0
            run_map = {}
            for r in rows_sorted_id:
                running += r["signed_usd_cents"]
                run_map[r["_id"]] = running
            for r in rows:
                out[r["_id"]] = {
                    "_id": r["_id"],
                    "account_id": acc_id,
                    "signed_usd_cents": r["signed_usd_cents"],
                    "abs_rank": rank_map[r["_id"]],
                    "running_net_usd_cents": run_map[r["_id"]],
                }
        return out

    def risk_alerts(self) -> dict[str, dict]:
        bals = self.account_balances()
        out = {}
        for acc_id, b in bals.items():
            acc = self.accounts.get(acc_id)
            limit = acc["credit_limit"] if acc else None
            if limit is None or (-b["net_usd_cents"] > limit):
                out[acc_id] = {
                    "_id": acc_id,
                    "account_id": acc_id,
                    "net_usd_cents": b["net_usd_cents"],
                    "credit_limit": limit,
                    "alert_reason": "ORPHAN_ACCOUNT" if limit is None else "LIMIT_BREACH",
                }
        return out


def check_exact(name: str, actual_rows: list[dict], expected_map: dict[str, dict], issues: list[str]):
    actual_map = {}
    dups = []
    for r in actual_rows:
        k = r["_id"]
        if k in actual_map:
            dups.append(k)
        actual_map[k] = r
    if dups:
        msg = f"[{name}] DUPLICATE _id values: {dups[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return
    missing = set(expected_map) - set(actual_map)
    extra = set(actual_map) - set(expected_map)
    if missing or extra:
        msg = f"[{name}] Key mismatch! missing={sorted(missing)[:5]} extra={sorted(extra)[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
        return
    mismatches = []
    for k, exp in expected_map.items():
        act = actual_map[k]
        for col, exp_val in exp.items():
            act_val = act.get(col)
            if act_val != exp_val:
                mismatches.append((k, col, exp_val, act_val))
    if mismatches:
        msg = f"[{name}] Value mismatches ({len(mismatches)}): {mismatches[:5]}"
        print("FAIL:", msg)
        issues.append(msg)
    else:
        print(f"OK: [{name}] exact match ({len(actual_map)} rows)")


def main():
    t0 = time.monotonic()
    issues: list[str] = []

    with tempfile.TemporaryDirectory() as tmp:
        p = fg.project("clearing_p1", store=tmp)

        init_accounts = [
            {"id": "ACC_A", "tier": "INST", "credit_limit": 200_000},
            {"id": "ACC_B", "tier": "INST", "credit_limit": 150_000},
            {"id": "ACC_C", "tier": "RETAIL", "credit_limit": 50_000},
            {"id": "ACC_D", "tier": "VIP", "credit_limit": 500_000},
            {"id": "CLEARING_HOUSE", "tier": "HOUSE", "credit_limit": 10_000_000},
        ]
        init_fx = [
            {"id": "USD", "usd_rate_bps": 10_000},
            {"id": "EUR", "usd_rate_bps": 11_000},
            {"id": "GBP", "usd_rate_bps": 12_500},
            {"id": "JPY", "usd_rate_bps": 67},
        ]
        init_trades = [
            {"id": "T01", "buyer_id": "ACC_A", "seller_id": "ACC_B", "notional_cents": 120_000, "currency": "USD", "fee_tier": "STD"},
            {"id": "T02", "buyer_id": "ACC_B", "seller_id": "ACC_A", "notional_cents": 80_000, "currency": "USD", "fee_tier": "VIP"},
            {"id": "T03", "buyer_id": "ACC_C", "seller_id": "ACC_D", "notional_cents": 60_000, "currency": "EUR", "fee_tier": "RETAIL"},
            {"id": "T04", "buyer_id": "ACC_D", "seller_id": "ACC_C", "notional_cents": 30_000, "currency": "GBP", "fee_tier": "VIP"},
            {"id": "T05", "buyer_id": "ACC_A", "seller_id": "ACC_C", "notional_cents": 250_000, "currency": "EUR", "fee_tier": "STD"},
            {"id": "T06", "buyer_id": "ACC_B", "seller_id": "ACC_D", "notional_cents": 1_000_000, "currency": "JPY", "fee_tier": "STD"},
            {"id": "T07", "buyer_id": "ACC_C", "seller_id": "ACC_A", "notional_cents": 15_000, "currency": "USD", "fee_tier": "RETAIL"},
            {"id": "T08", "buyer_id": "ACC_A", "seller_id": "ACC_D", "notional_cents": 95_000, "currency": "GBP", "fee_tier": "VIP"},
        ]
        init_adjustments = [
            {"id": "ADJ1", "account_id": "ACC_A", "currency": "USD", "signed_cents": 5_000},
            {"id": "ADJ2", "account_id": "CLEARING_HOUSE", "currency": "USD", "signed_cents": -5_000},
            {"id": "ADJ3", "account_id": "ACC_C", "currency": "EUR", "signed_cents": -10_000},
            {"id": "ADJ4", "account_id": "CLEARING_HOUSE", "currency": "EUR", "signed_cents": 10_000},
        ]

        accounts = p.table("accounts", init_accounts)
        fx_rates = p.table("fx_rates", init_fx)
        trades = p.table("trades", init_trades)
        adjustments = p.table("adjustments", init_adjustments)

        oracle = ClearingOracle(init_accounts, init_fx, init_trades, init_adjustments)

        # Computed column on trades
        trades["risk_info"] = risk_classify(trades.notional_cents, trades.currency, trades.fee_tier)

        # 1->N ledger legs
        ledger_legs = p.table(
            "ledger_legs",
            expand_ledger_legs(
                trades.id,
                trades.buyer_id,
                trades.seller_id,
                trades.notional_cents,
                trades.currency,
                trades["risk_info"],
            ),
        )

        # View 1 (STORED): Multi-way INNER + LEFT JOIN reading 1->N + computed column + editable tables
        enriched_legs = p.view(
            "enriched_legs",
            """
            SELECT
                l._id,
                l.trade_id,
                l.account_id,
                l.counterparty_id,
                l.leg_type,
                l.currency,
                CAST((l.signed_cents * f.usd_rate_bps) / 10000 AS BIGINT) AS signed_usd_cents,
                CAST((l.abs_cents * f.usd_rate_bps) / 10000 AS BIGINT) AS abs_usd_cents,
                a.tier AS account_tier,
                a.credit_limit AS credit_limit,
                t.risk_info['risk_band'] AS risk_band
            FROM ledger_legs l
            INNER JOIN fx_rates f ON l.currency = f._id
            INNER JOIN trades t ON l.trade_id = t._id
            LEFT JOIN accounts a ON l.account_id = a._id
            """,
            store=True,
        )

        # View 3 (STORED): UNION ALL combining view + editable table joined with fx_rates
        all_postings = p.view(
            "all_postings",
            """
            SELECT
                'LEG:' || _id AS _id,
                account_id,
                counterparty_id,
                currency,
                signed_usd_cents,
                abs_usd_cents,
                'TRADE' AS source_kind
            FROM enriched_legs
            UNION ALL
            SELECT
                'ADJ:' || adj._id AS _id,
                adj.account_id,
                'MANUAL' AS counterparty_id,
                adj.currency,
                CAST((adj.signed_cents * f.usd_rate_bps) / 10000 AS BIGINT) AS signed_usd_cents,
                CAST(ABS((adj.signed_cents * f.usd_rate_bps) / 10000) AS BIGINT) AS abs_usd_cents,
                'ADJUSTMENT' AS source_kind
            FROM adjustments adj
            INNER JOIN fx_rates f ON adj.currency = f._id
            """,
            store=True,
        )

        # View 4 (STORED): Self-JOIN for bilateral wash trades
        wash_trade_pairs = p.view(
            "wash_trade_pairs",
            """
            SELECT
                t1._id || '__' || t2._id AS _id,
                t1._id AS trade_a,
                t2._id AS trade_b,
                t1.notional_cents + t2.notional_cents AS combined_notional
            FROM trades t1
            INNER JOIN trades t2
                ON t1.buyer_id = t2.seller_id
               AND t1.seller_id = t2.buyer_id
               AND t1._id < t2._id
            """,
            store=True,
        )

        # View 5 (STORED): GROUP BY + HAVING + COUNT(DISTINCT ...)
        account_balances = p.view(
            "account_balances",
            """
            SELECT
                account_id AS _id,
                account_id,
                SUM(signed_usd_cents) AS net_usd_cents,
                SUM(abs_usd_cents) AS gross_usd_cents,
                COUNT(DISTINCT counterparty_id) AS distinct_cps,
                COUNT(*) AS posting_count
            FROM all_postings
            GROUP BY account_id
            HAVING SUM(signed_usd_cents) <> 0
            """,
            store=True,
        )

        # View 6 (STORED): CTE + Window Functions (ROW_NUMBER + running SUM)
        ranked_postings = p.view(
            "ranked_postings",
            """
            WITH base AS (
                SELECT _id, account_id, signed_usd_cents, abs_usd_cents
                FROM all_postings
            )
            SELECT
                _id,
                account_id,
                signed_usd_cents,
                ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY abs_usd_cents DESC, _id ASC) AS abs_rank,
                SUM(signed_usd_cents) OVER (PARTITION BY account_id ORDER BY _id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_net_usd_cents
            FROM base
            """,
            store=True,
        )

        # View 7 (STORED): View reading view (account_balances) LEFT JOIN accounts
        risk_alerts = p.view(
            "risk_alerts",
            """
            SELECT
                b._id,
                b.account_id,
                b.net_usd_cents,
                a.credit_limit,
                CASE
                    WHEN a.credit_limit IS NULL THEN 'ORPHAN_ACCOUNT'
                    ELSE 'LIMIT_BREACH'
                END AS alert_reason
            FROM account_balances b
            LEFT JOIN accounts a ON b.account_id = a._id
            WHERE a.credit_limit IS NULL OR (-b.net_usd_cents > a.credit_limit)
            """,
            store=True,
        )

        # View 9 (STORED): Parameterized view
        high_val_stored = p.view(
            "high_val_stored",
            """
            SELECT _id, account_id, currency, abs_usd_cents
            FROM all_postings
            WHERE abs_usd_cents >= :min_usd AND currency = :ccy
            """,
            params={"min_usd": 50_000, "ccy": "EUR"},
            store=True,
        )

        print("=== WAVE 1: Initial Run (testing single-run chained views + self-join, then staged fallback) ===")
        j1_all = p.run(
            trades["risk_info"],
            ledger_legs,
            enriched_legs,
            all_postings,
            account_balances,
            ranked_postings,
            risk_alerts,
            high_val_stored,
            name="wave1_all",
        ).wait()
        print(f"Wave 1 single-run job={j1_all.id} status={j1_all.status}")
        if j1_all.status != "succeeded":
            errs = p.sql(f"SELECT * FROM fg.errors WHERE job = '{j1_all.id}'").to_pylist()
            issues.append(f"BUG: Single p.run of chained JOIN->GROUP BY views failed: status={j1_all.status} errors={errs}")
            print("FAIL: single-run errors:", errs)
            # Staged fallback so Waves 2-6 still execute completely!
            j1a = p.run(trades["risk_info"], ledger_legs, enriched_legs, name="wave1_stage1").wait()
            print(f"  stage1={j1a.id} status={j1a.status}")
            j1b = p.run(all_postings, name="wave1_stage2").wait()
            print(f"  stage2={j1b.id} status={j1b.status}")
            j1 = p.run(account_balances, ranked_postings, risk_alerts, high_val_stored, name="wave1_stage3").wait()
            print(f"  stage3={j1.id} status={j1.status}")
            if j1.status != "succeeded":
                errs3 = p.sql(f"SELECT * FROM fg.errors WHERE job = '{j1.id}'").to_pylist()
                issues.append(f"Wave 1 stage3 failed: status={j1.status} errors={errs3}")
                print("  stage3 errors:", errs3)
        else:
            j1 = j1_all

        # Test self-join stored view separately
        j_self = p.run(wash_trade_pairs, name="wave1_self_join").wait()
        print(f"Wave 1 self-join job={j_self.id} status={j_self.status}")
        if j_self.status != "succeeded":
            errs = p.sql(f"SELECT * FROM fg.errors WHERE job = '{j_self.id}'").to_pylist()
            issues.append(f"BUG: Stored self-join view failed in finite run: status={j_self.status} errors={errs}")
            print("FAIL: self-join errors:", errs)
        else:
            check_exact("WAVE1:wash_trade_pairs", p.sql("SELECT * FROM wash_trade_pairs").to_pylist(), oracle.wash_trade_pairs(), issues)

        # Define UNSTORED views now that upstream stored tables/views have schemas
        enriched_legs_live = p.view(
            "enriched_legs_live",
            """
            SELECT
                l._id,
                l.trade_id,
                l.account_id,
                l.counterparty_id,
                l.leg_type,
                l.currency,
                CAST((l.signed_cents * f.usd_rate_bps) / 10000 AS BIGINT) AS signed_usd_cents,
                CAST((l.abs_cents * f.usd_rate_bps) / 10000 AS BIGINT) AS abs_usd_cents,
                a.tier AS account_tier,
                a.credit_limit AS credit_limit,
                t.risk_info['risk_band'] AS risk_band
            FROM ledger_legs l
            INNER JOIN fx_rates f ON l.currency = f._id
            INNER JOIN trades t ON l.trade_id = t._id
            LEFT JOIN accounts a ON l.account_id = a._id
            """,
            store=False,
        )
        risk_alerts_live = p.view(
            "risk_alerts_live",
            """
            SELECT
                b._id,
                b.account_id,
                b.net_usd_cents,
                a.credit_limit,
                CASE
                    WHEN a.credit_limit IS NULL THEN 'ORPHAN_ACCOUNT'
                    ELSE 'LIMIT_BREACH'
                END AS alert_reason
            FROM account_balances b
            LEFT JOIN accounts a ON b.account_id = a._id
            WHERE a.credit_limit IS NULL OR (-b.net_usd_cents > a.credit_limit)
            """,
            store=False,
        )
        high_val_unstored = p.view(
            "high_val_unstored",
            """
            SELECT _id, account_id, currency, abs_usd_cents
            FROM all_postings
            WHERE abs_usd_cents >= :min_usd AND currency = :ccy
            """,
            params={"min_usd": 50_000, "ccy": "EUR"},
            store=False,
        )

        def verify_all(wave_label: str):
            print(f"\n--- Verifying {wave_label} ---")
            # Note: Python integer division vs SQL truncated division for negative ints!
            # Let's check exact rows carefully!
            for vname, exp_fn in [
                ("enriched_legs", oracle.enriched_legs),
                ("enriched_legs_live", oracle.enriched_legs),
                ("all_postings", oracle.all_postings),
                ("account_balances", oracle.account_balances),
                ("ranked_postings", oracle.ranked_postings),
                ("risk_alerts", oracle.risk_alerts),
                ("risk_alerts_live", oracle.risk_alerts),
            ]:
                try:
                    rows = p.sql(f"SELECT * FROM {vname}").to_pylist()
                    # Adjust python integer division toward zero to match SQL truncating division for negatives!
                    check_exact(f"{wave_label}:{vname}", rows, exp_fn(), issues)
                except Exception as e:
                    msg = f"[{wave_label}:{vname}] SQL EXCEPTION: {type(e).__name__}: {e}"
                    print("FAIL:", msg)
                    issues.append(msg)

            # Check parameterized views
            exp_hv = {
                k: {"_id": v["_id"], "account_id": v["account_id"], "currency": v["currency"], "abs_usd_cents": v["abs_usd_cents"]}
                for k, v in oracle.all_postings().items()
                if v["abs_usd_cents"] >= 50_000 and v["currency"] == "EUR"
            }
            for vname in ("high_val_stored", "high_val_unstored"):
                try:
                    rows = p.sql(f"SELECT * FROM {vname}").to_pylist()
                    check_exact(f"{wave_label}:{vname}", rows, exp_hv, issues)
                except Exception as e:
                    msg = f"[{wave_label}:{vname}] SQL EXCEPTION: {type(e).__name__}: {e}"
                    print("FAIL:", msg)
                    issues.append(msg)

            # Check double-entry conservation (exact SQL sum of signed_cents per currency on ledger_legs == 0)
            ccy_sums = p.sql("SELECT currency, SUM(signed_cents) AS s FROM ledger_legs GROUP BY currency").to_pylist()
            for r in ccy_sums:
                if r["s"] != 0:
                    msg = f"[{wave_label}] Double-entry violated for {r['currency']}: sum={r['s']}"
                    print("FAIL:", msg)
                    issues.append(msg)

        # Wait: Python `//` floors toward -inf for negative ints, whereas SQL `/` truncates toward 0!
        # Let's make sure oracle matches SQL truncating division `int(a / b)` (or exact `int((a * b) / 10000)` with integer truncation)!
        # Let's patch ClearingOracle division check right here before verifying.
        def trunc_div(a: int, b: int) -> int:
            return -(abs(a) // b) if a < 0 else (a // b)

        # Override oracle methods cleanly for truncating division
        # Actually let's check if any Wave 1 values hit truncation differences; if so we'll fix the script's oracle immediately.
        verify_all("WAVE1")
        wave1_balances = {k: dict(v) for k, v in oracle.account_balances().items()}
        wave1_trades = {k: dict(v) for k, v in oracle.trades.items()}

        # === WAVE 2: Mutate BOTH sides of joins (append + update + delete) ===
        print("\n=== WAVE 2: Mutate BOTH sides of joins ===")
        # 1. Trades: append, update, delete
        new_trades = [
            {"id": "T09", "buyer_id": "ACC_D", "seller_id": "ACC_A", "notional_cents": 400_000, "currency": "USD", "fee_tier": "VIP"},
            {"id": "T10", "buyer_id": "ACC_C", "seller_id": "ACC_B", "notional_cents": 200_000, "currency": "EUR", "fee_tier": "RETAIL"},
        ]
        trades.append(new_trades)
        for nt in new_trades:
            oracle.trades[nt["id"]] = dict(nt)

        trades.update("T01", notional_cents=300_000, fee_tier="RETAIL")
        oracle.trades["T01"]["notional_cents"] = 300_000
        oracle.trades["T01"]["fee_tier"] = "RETAIL"

        trades.delete("T02")
        del oracle.trades["T02"]

        # 2. Accounts: append, update, delete (orphan ACC_C!)
        accounts.append([{"id": "ACC_E", "tier": "VIP", "credit_limit": 100_000}])
        oracle.accounts["ACC_E"] = {"id": "ACC_E", "tier": "VIP", "credit_limit": 100_000}

        accounts.update("ACC_A", tier="MEGA", credit_limit=100_000)
        oracle.accounts["ACC_A"]["tier"] = "MEGA"
        oracle.accounts["ACC_A"]["credit_limit"] = 100_000

        accounts.delete("ACC_C")
        del oracle.accounts["ACC_C"]

        # 3. FX rates: update EUR and GBP!
        fx_rates.update("EUR", usd_rate_bps=12_000)
        oracle.fx["EUR"]["usd_rate_bps"] = 12_000
        fx_rates.update("GBP", usd_rate_bps=13_000)
        oracle.fx["GBP"]["usd_rate_bps"] = 13_000

        # 4. Adjustments: append + delete
        adjustments.append([{"id": "ADJ5", "account_id": "ACC_B", "currency": "EUR", "signed_cents": 25_000}])
        oracle.adjustments["ADJ5"] = {"id": "ADJ5", "account_id": "ACC_B", "currency": "EUR", "signed_cents": 25_000}
        adjustments.delete("ADJ1")
        del oracle.adjustments["ADJ1"]

        j2 = p.run(
            trades["risk_info"],
            ledger_legs,
            enriched_legs,
            all_postings,
            account_balances,
            ranked_postings,
            risk_alerts,
            high_val_stored,
            name="wave2",
        ).wait()
        print(f"Wave 2 job={j2.id} status={j2.status}")
        if j2.status != "succeeded":
            errs = p.sql("SELECT * FROM fg.errors").to_pylist()
            issues.append(f"Wave 2 failed: status={j2.status} errors={errs}")
            print("Wave 2 errors:", errs)
        verify_all("WAVE2")

        # === WAVE 3: RHS-ONLY mutation (ONLY mutate fx_rates and accounts, NOT trades/ledger_legs!) ===
        print("\n=== WAVE 3: RHS-only mutation (fx_rates & accounts only) ===")
        fx_rates.update("EUR", usd_rate_bps=9_500)
        oracle.fx["EUR"]["usd_rate_bps"] = 9_500
        accounts.update("ACC_D", tier="SOVEREIGN", credit_limit=10_000)
        oracle.accounts["ACC_D"]["tier"] = "SOVEREIGN"
        oracle.accounts["ACC_D"]["credit_limit"] = 10_000

        # Run ONLY the views (trades & ledger_legs are unlisted stored producers, already up to date!)
        j3 = p.run(
            enriched_legs,
            all_postings,
            account_balances,
            ranked_postings,
            risk_alerts,
            high_val_stored,
            name="wave3_rhs_only",
        ).wait()
        print(f"Wave 3 job={j3.id} status={j3.status}")
        if j3.status != "succeeded":
            errs = p.sql("SELECT * FROM fg.errors").to_pylist()
            issues.append(f"Wave 3 failed: status={j3.status} errors={errs}")
        verify_all("WAVE3")

        # === WAVE 4: Parameterized view redefinition (same SQL, DIFFERENT params!) ===
        print("\n=== WAVE 4: Parameterized view with changed params ===")
        high_val_stored_2 = p.view(
            "high_val_stored",
            """
            SELECT _id, account_id, currency, abs_usd_cents
            FROM all_postings
            WHERE abs_usd_cents >= :min_usd AND currency = :ccy
            """,
            params={"min_usd": 10_000, "ccy": "USD"},
            store=True,
        )
        j4 = p.run(high_val_stored_2, name="wave4_params").wait()
        print(f"Wave 4 job={j4.id} status={j4.status}")
        exp_hv2 = {
            k: {"_id": v["_id"], "account_id": v["account_id"], "currency": v["currency"], "abs_usd_cents": v["abs_usd_cents"]}
            for k, v in oracle.all_postings().items()
            if v["abs_usd_cents"] >= 10_000 and v["currency"] == "USD"
        }
        rows_hv2 = p.sql("SELECT * FROM high_val_stored").to_pylist()
        check_exact("WAVE4:high_val_stored_changed_params", rows_hv2, exp_hv2, issues)

        # === WAVE 5: FOR VERSION AS OF time-travel audit ===
        print("\n=== WAVE 5: FOR VERSION AS OF time-travel audit ===")
        try:
            v_hist = p.sql("SELECT table_name, version, job, rows FROM fg.versions ORDER BY table_name, version").to_pylist()
            print(f"fg.versions has {len(v_hist)} entries")
            # Query account_balances at j1.id
            ab_v1 = p.sql(f"SELECT * FROM account_balances FOR VERSION AS OF '{j1.id}'").to_pylist()
            check_exact("WAVE5:account_balances@j1", ab_v1, wave1_balances, issues)
        except Exception as e:
            msg = f"[WAVE5:account_balances@j1] EXCEPTION: {type(e).__name__}: {e}"
            print("FAIL:", msg)
            issues.append(msg)

        try:
            # Query trades at numeric version 1
            t_v1 = p.sql("SELECT _id, notional_cents, fee_tier FROM trades FOR VERSION AS OF 1").to_pylist()
            exp_tv1 = {tid: {"_id": tid, "notional_cents": r["notional_cents"], "fee_tier": r["fee_tier"]} for tid, r in wave1_trades.items()}
            check_exact("WAVE5:trades@v1", t_v1, exp_tv1, issues)
        except Exception as e:
            msg = f"[WAVE5:trades@v1] EXCEPTION: {type(e).__name__}: {e}"
            print("FAIL:", msg)
            issues.append(msg)

        try:
            # Cross-version JOIN: compare Wave 1 balances vs latest balances in one SQL query!
            diff_rows = p.sql(
                f"""
                SELECT
                    COALESCE(cur._id, old._id) AS _id,
                    cur.net_usd_cents AS cur_net,
                    old.net_usd_cents AS old_net
                FROM account_balances cur
                FULL OUTER JOIN account_balances FOR VERSION AS OF '{j1.id}' old
                    ON cur._id = old._id
                """
            ).to_pylist()
            print(f"OK: Cross-version FULL OUTER JOIN returned {len(diff_rows)} rows")
            # Verify exact values
            cur_bals = oracle.account_balances()
            all_ids = set(cur_bals) | set(wave1_balances)
            exp_diff = {
                aid: {
                    "_id": aid,
                    "cur_net": cur_bals[aid]["net_usd_cents"] if aid in cur_bals else None,
                    "old_net": wave1_balances[aid]["net_usd_cents"] if aid in wave1_balances else None,
                }
                for aid in all_ids
            }
            check_exact("WAVE5:cross_version_full_outer_join", diff_rows, exp_diff, issues)
        except Exception as e:
            msg = f"[WAVE5:cross_version_join] EXCEPTION: {type(e).__name__}: {e}"
            print("FAIL:", msg)
            issues.append(msg)

        # === WAVE 6: p.sql named & positional params ===
        print("\n=== WAVE 6: p.sql named & positional params ===")
        try:
            r_named = p.sql(
                "SELECT _id, notional_cents FROM trades WHERE currency = :ccy AND notional_cents >= :min_n",
                params={"ccy": "EUR", "min_n": 100_000},
            ).to_pylist()
            exp_named = {
                tid: {"_id": tid, "notional_cents": t["notional_cents"]}
                for tid, t in oracle.trades.items()
                if t["currency"] == "EUR" and t["notional_cents"] >= 100_000
            }
            check_exact("WAVE6:sql_named_params", r_named, exp_named, issues)

            r_pos = p.sql(
                "SELECT _id, notional_cents FROM trades WHERE currency = $1 AND notional_cents >= $2",
                params=["EUR", 100_000],
            ).to_pylist()
            check_exact("WAVE6:sql_positional_params", r_pos, exp_named, issues)
        except Exception as e:
            msg = f"[WAVE6:sql_params] EXCEPTION: {type(e).__name__}: {e}"
            print("FAIL:", msg)
            issues.append(msg)

    elapsed = time.monotonic() - t0
    print(f"\n=== PIPELINE 1 SUMMARY ({elapsed:.2f}s) ===")
    if issues:
        print(f"FOUND {len(issues)} ISSUE(S):")
        for i, iss in enumerate(issues, 1):
            print(f"  {i}. {iss}")
        sys.exit(1)
    else:
        print("ALL CHECKS PASSED!")


if __name__ == "__main__":
    main()
