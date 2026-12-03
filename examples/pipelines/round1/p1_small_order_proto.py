"""Pipeline 1: Small Order-Enrichment Prototype (3 ops, 200 orders).

Measures:
1. Define & load 200 orders + 3 ops (normalize -> risk_score -> summary Value)
2. Cold run + p.get
3. Warm cache-hit rerun
4. Single-use ad-hoc p.sql(...)
5. Adding a single-use diagnostic op (unbatched row op) + run
6. WIP overwrite of risk_score (changed body, same name) + rerun
7. Small append (10 rows) + incremental rerun
8. Repro check of Fieldgraph bug: unbatched sync row->row chain in one p.run()
"""

import json
import random
import resource
import tempfile
import time
from collections.abc import Iterator

import fieldgraph as fg

FX_RATES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067}
HIGH_RISK_COUNTRIES = {"NG", "RU", "BR", "ID"}


def make_orders(n: int, start: int = 0, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + start)
    merchants = [f"m_{i:02d}" for i in range(12)]
    countries = ["US", "GB", "DE", "CA", "JP", "BR", "NG", "FR"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    rows = []
    for i in range(start, start + n):
        cur = rng.choice(currencies)
        amt = rng.randint(500, 180_000)
        if cur == "JPY":
            amt *= 100
        rows.append(
            {
                "id": f"ord_{i:05d}",
                "order_ts": 1_730_000_000 + i * 37,
                "customer_id": f"cust_{rng.randint(1, 80):04d}",
                "merchant": rng.choice(merchants),
                "country": rng.choice(countries),
                "currency": cur,
                "amount_cents": amt,
                "items_count": rng.randint(1, 8),
                "payment_method": rng.choice(methods),
                "ip_risk": round(rng.random(), 4),
                "is_new_account": rng.random() < 0.25,
            }
        )
    return rows


def normalize_order_batch(
    amount_cents: list[int],
    currency: list[str],
    items_count: list[int],
    country: list[str],
    payment_method: list[str],
) -> list[dict]:
    out = []
    for amt, cur, cnt, ctry, pm in zip(
        amount_cents, currency, items_count, country, payment_method
    ):
        rate = FX_RATES.get(cur, 1.0)
        usd = round((amt / 100.0) * rate, 2)
        unit = round(usd / max(cnt, 1), 2)
        out.append(
            {
                "amount_usd": usd,
                "unit_usd": unit,
                "country_norm": ctry.upper(),
                "is_crypto": pm == "crypto",
            }
        )
    return out


def risk_score_v1_batch(
    norm: list[dict], ip_risk: list[float], is_new_account: list[bool]
) -> list[dict]:
    out = []
    for nm, ipr, is_new in zip(norm, ip_risk, is_new_account):
        score = ipr * 45.0
        if nm["amount_usd"] > 800.0:
            score += 22.0
        elif nm["amount_usd"] > 300.0:
            score += 10.0
        if nm["country_norm"] in HIGH_RISK_COUNTRIES:
            score += 18.0
        if nm["is_crypto"]:
            score += 15.0
        if is_new:
            score += 12.0
        score = round(min(score, 100.0), 2)
        band = "high" if score >= 70.0 else ("medium" if score >= 40.0 else "low")
        out.append({"score": score, "band": band, "amount_usd": nm["amount_usd"]})
    return out


def risk_score_v2_batch(
    norm: list[dict], ip_risk: list[float], is_new_account: list[bool]
) -> list[dict]:
    out = []
    for nm, ipr, is_new in zip(norm, ip_risk, is_new_account):
        score = ipr * 40.0 + min(nm["unit_usd"] / 40.0, 20.0)
        if nm["amount_usd"] > 600.0:
            score += 24.0
        if nm["country_norm"] in HIGH_RISK_COUNTRIES:
            score += 20.0
        if nm["is_crypto"]:
            score += 18.0
        if is_new:
            score += 10.0
        score = round(min(score, 100.0), 2)
        band = "high" if score >= 65.0 else ("medium" if score >= 35.0 else "low")
        out.append({"score": score, "band": band, "amount_usd": nm["amount_usd"]})
    return out


def summarize_risk(rows: Iterator[dict]) -> dict:
    n = 0
    high = 0
    med = 0
    total_score = 0.0
    gmv_at_risk = 0.0
    for r in rows:
        rk = r["risk"]
        if rk is None:
            continue
        n += 1
        total_score += rk["score"]
        if rk["band"] == "high":
            high += 1
            gmv_at_risk += rk["amount_usd"]
        elif rk["band"] == "medium":
            med += 1
    return {
        "orders": n,
        "high_risk": high,
        "medium_risk": med,
        "mean_score": round(total_score / max(n, 1), 3),
        "gmv_at_risk_usd": round(gmv_at_risk, 2),
    }


def diag_flag(risk: dict, country: str, merchant: str) -> str:
    if risk["band"] == "high" and country in HIGH_RISK_COUNTRIES:
        return f"ESCALATE:{merchant}"
    if risk["band"] == "high":
        return f"REVIEW:{merchant}"
    return "OK"


# Unbatched row ops to reproduce the live-chain None bug
def row_step1(amount_cents: int) -> float:
    return round(amount_cents / 100.0, 2)


def row_step2(usd: float) -> float:
    return usd * 1.1


def rss_mib() -> dict:
    self_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    child_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0
    return {"self_mib": round(self_mb, 1), "children_mib": round(child_mb, 1)}


def job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        """
        SELECT op,
               COUNT(*) AS n_calls,
               COALESCE(SUM(rows_in), 0) AS rows_in,
               COALESCE(SUM(rows_out), 0) AS rows_out,
               COALESCE(SUM(rows_cached), 0) AS rows_cached,
               ROUND(COALESCE(SUM(wait_s), 0.0), 4) AS wait_s,
               ROUND(COALESCE(SUM(worker_s), 0.0), 4) AS worker_s,
               ROUND(COALESCE(SUM(transfer_s), 0.0), 4) AS transfer_s,
               COALESCE(SUM(bytes_in), 0) AS bytes_in,
               COALESCE(SUM(bytes_out), 0) AS bytes_out
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    errs = p.sql(
        "SELECT COUNT(*) AS n FROM fg.errors WHERE job = $1", [job_id]
    ).to_pylist()[0]["n"]
    return {"calls_by_op": calls, "errors": errs}


def main() -> None:
    report: dict = {"pipeline": "p1_small_order_proto", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p1_") as tmpdir:
        # 1. Define & load
        t0 = time.perf_counter()
        p = fg.project("p1_orders", store=tmpdir)
        orders = p.table("orders", make_orders(200, start=0))

        batch_cfg = fg.Batch(max_items=64)
        norm_op = fg.op(normalize_order_batch, name="normalize_order", batch=batch_cfg)
        risk_op = fg.op(risk_score_v1_batch, name="risk_score", batch=batch_cfg)
        sum_op = fg.op(summarize_risk, name="summarize_risk")

        orders["norm"] = norm_op(
            orders.amount_cents,
            orders.currency,
            orders.items_count,
            orders.country,
            orders.payment_method,
        )
        orders["risk"] = risk_op(orders.norm, orders.ip_risk, orders.is_new_account)
        summary = sum_op(orders)
        t_def = time.perf_counter() - t0
        report["phases"].append({"phase": "define_and_load_200", "wall_s": round(t_def, 4)})

        # 2. Cold run
        t0 = time.perf_counter()
        j_cold = p.run(orders.norm, orders.risk, summary, name="cold_run").wait(120)
        t_cold = time.perf_counter() - t0
        t_get0 = time.perf_counter()
        sum_v1 = p.get(summary)
        risk_col = p.get(orders.risk)
        t_get = time.perf_counter() - t_get0
        report["phases"].append(
            {
                "phase": "cold_run",
                "status": j_cold.status,
                "wall_s": round(t_cold, 4),
                "rows_per_s": round(200 / max(t_cold, 1e-6), 1),
                "p_get_s": round(t_get, 4),
                "summary": sum_v1,
                "risk_len": len(risk_col),
                **job_stats(p, j_cold.id),
            }
        )

        # 3. Warm cache-hit rerun
        t0 = time.perf_counter()
        j_warm = p.run(orders.norm, orders.risk, summary, name="warm_rerun").wait(120)
        t_warm = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "warm_rerun",
                "status": j_warm.status,
                "wall_s": round(t_warm, 4),
                **job_stats(p, j_warm.id),
            }
        )

        # 4. Single-use ad-hoc p.sql
        t0 = time.perf_counter()
        adhoc = p.sql(
            """
            SELECT merchant,
                   COUNT(*) AS n_orders,
                   ROUND(AVG(risk['score']), 2) AS avg_score
            FROM orders
            GROUP BY merchant
            ORDER BY avg_score DESC
            """
        ).to_pylist()
        t_sql = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "adhoc_sql",
                "wall_s": round(t_sql, 4),
                "rows_returned": len(adhoc),
                "top_merchant": adhoc[0] if adhoc else None,
            }
        )

        # 5. Single-use diagnostic op (unbatched row op over already-committed risk column)
        t0 = time.perf_counter()
        diag_op = fg.op(diag_flag, name="diag_flag")
        orders["diag"] = diag_op(orders.risk, orders.country, orders.merchant)
        t_diag_def = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_diag = p.run(orders.diag, name="single_use_diag").wait(120)
        t_diag_run = time.perf_counter() - t0
        t_get0 = time.perf_counter()
        diag_vals = p.get(orders.diag)
        t_diag_get = time.perf_counter() - t_get0
        escalations = sum(1 for x in diag_vals if x and x.startswith("ESCALATE:"))
        none_count = sum(1 for x in diag_vals if x is None)
        report["phases"].append(
            {
                "phase": "single_use_diag_op_unbatched",
                "status": j_diag.status,
                "define_s": round(t_diag_def, 4),
                "wall_s": round(t_diag_run, 4),
                "rows_per_s": round(200 / max(t_diag_run, 1e-6), 1),
                "p_get_s": round(t_diag_get, 4),
                "escalations": escalations,
                "none_count": none_count,
                **job_stats(p, j_diag.id),
            }
        )

        # 6. WIP overwrite of risk_score (body changed, same name) + rerun
        t0 = time.perf_counter()
        risk_op_v2 = fg.op(risk_score_v2_batch, name="risk_score", batch=batch_cfg)
        orders["risk"] = risk_op_v2(orders.norm, orders.ip_risk, orders.is_new_account)
        summary_v2 = sum_op(orders)
        t_ow_def = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_ow = p.run(orders.risk, summary_v2, name="wip_overwrite_risk").wait(120)
        t_ow_run = time.perf_counter() - t0
        sum_after_ow = p.get(summary_v2)
        report["phases"].append(
            {
                "phase": "wip_overwrite_risk",
                "status": j_ow.status,
                "define_s": round(t_ow_def, 4),
                "wall_s": round(t_ow_run, 4),
                "summary_v2": sum_after_ow,
                "changed_vs_v1": sum_after_ow != sum_v1,
                **job_stats(p, j_ow.id),
            }
        )

        # 7. Append 10 rows + incremental rerun
        t0 = time.perf_counter()
        orders.append(make_orders(10, start=200))
        t_app = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_inc = p.run(orders.norm, orders.risk, summary_v2, name="incremental_append_10").wait(120)
        t_inc = time.perf_counter() - t0
        sum_inc = p.get(summary_v2)
        report["phases"].append(
            {
                "phase": "append_10_and_rerun",
                "status": j_inc.status,
                "append_s": round(t_app, 4),
                "wall_s": round(t_inc, 4),
                "summary_inc": sum_inc,
                **job_stats(p, j_inc.id),
            }
        )

        # 8. Minimal repro inside p1 of unbatched sync row->row chain bug
        probe = p.table("probe_orders", make_orders(10, start=900))
        probe["usd"] = fg.op(row_step1, name="row_step1")(probe.amount_cents)
        probe["usd_tax"] = fg.op(row_step2, name="row_step2")(probe.usd)
        t0 = time.perf_counter()
        j_bug = p.run(probe.usd, probe.usd_tax, name="repro_unbatched_chain").wait(60)
        t_bug = time.perf_counter() - t0
        bug_errs = p.sql(
            "SELECT op, error_type, message FROM fg.errors WHERE job = $1 LIMIT 2",
            [j_bug.id],
        ).to_pylist()
        report["phases"].append(
            {
                "phase": "bug_repro_unbatched_sync_chain",
                "status": j_bug.status,
                "wall_s": round(t_bug, 4),
                "usd_non_null": sum(1 for x in p.get(probe.usd) if x is not None),
                "usd_tax_non_null": sum(1 for x in p.get(probe.usd_tax) if x is not None),
                "sample_errors": bug_errs,
            }
        )

        report["peak_rss"] = rss_mib()

    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
