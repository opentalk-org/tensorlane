"""Pipeline 2: Complex E-Commerce Fraud & Order Triage Pipeline (15+ ops, 3 SQL views, 3,000 orders).

Features exercised:
- Editable lookup table (`merchants`, 40 rows) + main `orders` table (3,000 rows)
- Unbatched row op (`merchant_tier`)
- Batched ops (`fg.Batch(max_items=64)`): normalize, payment payload parser, CPU blake2b device hashing,
  geo mismatch, behavioral score, fraud composite score, triage decision, line-item scoring
- Async enrichment (`concurrency=16`) with realistic 5-25ms API latency + 4% 60ms tail skew
- Flaky async payment gateway (`concurrency=16`, `retries=3`) with transient errors recovering on retry
  AND 5 permanent poison rows recorded in `fg.errors`
- 1->N line-item expansion (`yield`) producing ~6,000 line items
- Stateful `by="merchant"` velocity stream with `resume="state"` checkpointing
- SQL `row_view` (join + filter) and `set_view` (`GROUP BY merchant`)
- Summary `Value` stream-reduce ops
- Full WIP workflow: cold run, warm rerun, ad-hoc SQL (including `fg.calls` & `fg.errors`),
  single-use exploratory op, middle-op overwrite (`fraud_composite_score`),
  incremental append (50 orders) + update (5 orders) + rerun.
"""

import asyncio
import dataclasses
import hashlib
import json
import random
import resource
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import fieldgraph as fg

FX_RATES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067, "AUD": 0.65}
HIGH_RISK_COUNTRIES = {"NG", "RU", "BR", "ID", "VN"}
POISON_IDS = {"ord_00100", "ord_00500", "ord_01000", "ord_01500", "ord_02000"}
TRANSIENT_1_IDS = {f"ord_{i:05d}" for i in range(50, 2950, 50)}  # 58 orders fail once then recover
TRANSIENT_2_IDS = {f"ord_{i:05d}" for i in range(125, 2900, 200)}  # 14 orders fail twice then recover


@dataclasses.dataclass
class VelocityState:
    count: int = 0
    rolling_usd: float = 0.0
    last_ts: int = 0


FRESH_VEL = VelocityState()


def make_merchants(n: int = 40) -> list[dict]:
    rng = random.Random(101)
    cats = ["electronics", "digital_goods", "apparel", "travel", "gaming", "grocery", "luxury"]
    rows = []
    for i in range(n):
        rows.append(
            {
                "id": f"m_{i:02d}",
                "category": cats[i % len(cats)],
                "chargeback_rate_bps": rng.randint(15, 220),
                "tenure_days": rng.randint(10, 1800),
            }
        )
    return rows


def make_orders(n: int, start: int = 0, seed: int = 777) -> list[dict]:
    rng = random.Random(seed + start)
    merchants = [f"m_{i:02d}" for i in range(40)]
    countries = ["US", "GB", "DE", "CA", "JP", "AU", "FR", "BR", "NG", "VN"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY", "AUD"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    skus = ["SKU-PHONE", "SKU-GIFT", "SKU-SHOE", "SKU-GPU", "SKU-TKT", "SKU-BOOK", "SKU-WATCH"]
    rows = []
    for i in range(start, start + n):
        cur = rng.choice(currencies)
        amt = rng.randint(800, 250_000)
        if cur == "JPY":
            amt *= 100
        n_items = rng.randint(1, 3)
        chosen_skus = ",".join(rng.choice(skus) for _ in range(n_items))
        avs = rng.choice(["Y", "Y", "Y", "N", "U"])
        cvv = rng.choice(["M", "M", "M", "N"])
        pay_meta = f"bin={rng.randint(400000, 559999)};avs={avs};cvv={cvv};3ds={rng.randint(0, 1)}"
        dev_fp = f"ua=Chrome/{rng.randint(110,131)};tz={rng.choice(['UTC','EST','PST','CET','JST'])};scr={rng.choice(['1920x1080','1440x900','390x844'])};d={rng.randint(1, 900)}"
        rows.append(
            {
                "id": f"ord_{i:05d}",
                "order_ts": 1_730_000_000 + i * 19,
                "customer_id": f"cust_{rng.randint(1, 750):04d}",
                "merchant": rng.choice(merchants),
                "country": rng.choice(countries),
                "currency": cur,
                "amount_cents": amt,
                "items_count": n_items,
                "skus_csv": chosen_skus,
                "payment_method": rng.choice(methods),
                "pay_meta": pay_meta,
                "device_fp": dev_fp,
                "ip_addr": f"{rng.randint(11, 223)}.{rng.randint(0,255)}.{rng.randint(0,255)}.{rng.randint(1,254)}",
                "is_new_account": rng.random() < 0.22,
            }
        )
    return rows


# 1. Unbatched row op on merchants lookup table
def merchant_tier(chargeback_rate_bps: int, tenure_days: int, category: str) -> str:
    if chargeback_rate_bps >= 150 or (category in ("digital_goods", "gaming") and tenure_days < 90):
        return "high_risk"
    if chargeback_rate_bps >= 75:
        return "elevated"
    return "standard"


# 2. Batched normalize
def normalize_order(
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
        usd = round((amt / 100.0) * FX_RATES.get(cur, 1.0), 2)
        out.append(
            {
                "amount_usd": usd,
                "unit_usd": round(usd / max(cnt, 1), 2),
                "country_norm": ctry.upper(),
                "is_crypto": pm == "crypto",
            }
        )
    return out


# 3. Batched payment payload parser (CPU string parsing)
def parse_payment_payload(pay_meta: list[str], payment_method: list[str]) -> list[dict]:
    out = []
    for raw, pm in zip(pay_meta, payment_method):
        kv = {}
        for part in raw.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                kv[k] = v
        avs_mismatch = kv.get("avs") != "Y"
        cvv_mismatch = kv.get("cvv") != "M"
        no_3ds = kv.get("3ds") != "1"
        risk_pts = (15.0 if avs_mismatch else 0.0) + (20.0 if cvv_mismatch else 0.0) + (8.0 if no_3ds else 0.0)
        if pm == "crypto":
            risk_pts += 12.0
        out.append(
            {
                "bin_prefix": kv.get("bin", "000000")[:4],
                "avs_mismatch": avs_mismatch,
                "cvv_mismatch": cvv_mismatch,
                "pay_risk": risk_pts,
            }
        )
    return out


# 4. Batched CPU feature hashing (blake2b feature buckets)
def hash_device_features(device_fp: list[str], customer_id: list[str]) -> list[dict]:
    out = []
    for fp, cid in zip(device_fp, customer_id):
        tokens = fp.split(";") + [f"c={cid}"]
        buckets = [0] * 8
        for tok in tokens:
            h = hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest()
            idx = h[0] & 7
            sign = 1 if (h[1] & 1) else -1
            buckets[idx] += sign
        fp_hash = hashlib.blake2b(fp.encode("utf-8"), digest_size=6).hexdigest()
        norm_sq = sum(b * b for b in buckets)
        out.append({"fp_hash": fp_hash, "buckets": buckets, "norm_sq": norm_sq})
    return out


# 5. Async IP intel enrichment (concurrency=16, 5-25ms + 4% 60ms tail skew)
async def enrich_ip_intel(ip_addr: str, country: str) -> dict:
    # Deterministic per-IP latency so benchmark is reproducible
    h = int.from_bytes(hashlib.blake2b(ip_addr.encode("utf-8"), digest_size=4).digest(), "little")
    if (h % 25) == 0:
        delay_ms = 60.0
    else:
        delay_ms = 5.0 + (h % 21)
    await asyncio.sleep(delay_ms / 1000.0)
    ip_countries = ["US", "GB", "DE", "CA", "JP", "AU", "FR", "BR", "NG", "RU"]
    ip_ctry = country if (h % 5) != 0 else ip_countries[(h >> 8) % len(ip_countries)]
    is_vpn = (h % 11) == 0
    is_tor = (h % 47) == 0
    ip_score = round(((h >> 12) % 1000) / 1000.0, 4)
    return {
        "ip_country": ip_ctry,
        "is_vpn": is_vpn,
        "is_tor": is_tor,
        "ip_score": ip_score,
        "latency_ms": delay_ms,
    }


# 6. Flaky payment gateway check (async concurrency=16, retries=3, transient + permanent poison rows)
async def flaky_gateway_check(order_id: str, amount_cents: int, attempt_dir: str) -> dict:
    await asyncio.sleep(0.002)
    if order_id in POISON_IDS:
        raise ValueError(f"POISON_PAYLOAD: corrupt EMV cryptogram for {order_id}")
    if order_id in TRANSIENT_1_IDS or order_id in TRANSIENT_2_IDS:
        marker = Path(attempt_dir) / f"{order_id}.cnt"
        with open(marker, "a") as f:
            f.write("x\n")
        attempts = len(marker.read_text().splitlines())
        needed = 3 if order_id in TRANSIENT_2_IDS else 2
        if attempts < needed:
            raise RuntimeError(f"TRANSIENT_GATEWAY_503: {order_id} attempt={attempts}")
    return {
        "gw_ok": True,
        "auth_code": f"AUTH{(amount_cents % 99991):05d}",
        "gw_risk": 5.0 if amount_cents > 150_000 else 1.0,
    }


# 7. Batched geo mismatch score
def geo_mismatch_score(norm: list[dict], ip_intel: list[dict]) -> list[float]:
    out = []
    for nm, ip in zip(norm, ip_intel):
        s = ip["ip_score"] * 30.0
        if nm["country_norm"] != ip["ip_country"]:
            s += 22.0
        if nm["country_norm"] in HIGH_RISK_COUNTRIES:
            s += 14.0
        if ip["is_vpn"]:
            s += 12.0
        if ip["is_tor"]:
            s += 25.0
        out.append(round(min(s, 100.0), 2))
    return out


# 8. Batched behavioral score
def behavioral_score(
    device_hash: list[dict], parsed_pay: list[dict], is_new_account: list[bool]
) -> list[float]:
    out = []
    for dh, pp, is_new in zip(device_hash, parsed_pay, is_new_account):
        s = pp["pay_risk"] + min(dh["norm_sq"] * 1.5, 25.0)
        if is_new:
            s += 14.0
        out.append(round(min(s, 100.0), 2))
    return out


# 9a. Middle op (v1): fraud composite score (handles None from poison gateway rows)
def fraud_composite_v1(
    geo_score: list[float],
    behav_score: list[float],
    gw: list[dict | None],
    norm: list[dict],
) -> list[float]:
    out = []
    for g, b, gres, nm in zip(geo_score, behav_score, gw, norm):
        if gres is None:
            out.append(99.9)
            continue
        amt_boost = 15.0 if nm["amount_usd"] > 1000.0 else (6.0 if nm["amount_usd"] > 400.0 else 0.0)
        score = 0.45 * g + 0.40 * b + gres["gw_risk"] + amt_boost
        out.append(round(min(score, 100.0), 2))
    return out


# 9b. Middle op (v2 WIP overwrite): heavier behavioral weight + stricter amount boost
def fraud_composite_v2(
    geo_score: list[float],
    behav_score: list[float],
    gw: list[dict | None],
    norm: list[dict],
) -> list[float]:
    out = []
    for g, b, gres, nm in zip(geo_score, behav_score, gw, norm):
        if gres is None:
            out.append(99.9)
            continue
        amt_boost = 22.0 if nm["amount_usd"] > 750.0 else (8.0 if nm["amount_usd"] > 250.0 else 0.0)
        score = 0.35 * g + 0.55 * b + gres["gw_risk"] * 1.5 + amt_boost
        out.append(round(min(score, 100.0), 2))
    return out


# 10. Batched triage decision
def triage_decision(fraud_score: list[float], gw: list[dict | None]) -> list[str]:
    out = []
    for sc, gres in zip(fraud_score, gw):
        if gres is None:
            out.append("gateway_error")
        elif sc >= 72.0:
            out.append("block")
        elif sc >= 45.0:
            out.append("review")
        else:
            out.append("approve")
    return out


# 11. 1->N line-item expansion (yield)
def expand_line_items(
    order_id: str, merchant: str, skus_csv: str, norm: dict
) -> Iterator[dict]:
    skus = skus_csv.split(",")
    unit = norm["unit_usd"]
    for idx, sku in enumerate(skus):
        yield {
            "id": f"{order_id}_li{idx}",
            "order_id": order_id,
            "merchant": merchant,
            "sku": sku,
            "unit_usd": unit,
            "idx": idx,
        }


# 12. Batched line-item risk scorer
def score_line_item(sku: list[str], unit_usd: list[float]) -> list[float]:
    hot_skus = {"SKU-GIFT": 35.0, "SKU-GPU": 28.0, "SKU-WATCH": 22.0, "SKU-PHONE": 18.0}
    out = []
    for s, u in zip(sku, unit_usd):
        base = hot_skus.get(s, 5.0)
        if u > 500.0:
            base += 20.0
        out.append(round(min(base, 100.0), 2))
    return out


# 13. Stateful by="merchant" velocity stream with resume checkpointing
def merchant_velocity(
    rows: Iterator[dict], state: VelocityState = FRESH_VEL
) -> Iterator[dict | VelocityState]:
    cnt = state.count
    rolling = state.rolling_usd
    last_ts = state.last_ts
    for r in rows:
        cnt += 1
        amt = (r["amount_cents"] or 0) / 100.0
        rolling = rolling * 0.9 + amt
        dt = max(1, (r["order_ts"] or 0) - last_ts) if last_ts else 60
        last_ts = r["order_ts"] or last_ts
        burst = round(amt / max(rolling / max(min(cnt, 10), 1), 1.0), 3)
        yield {
            "id": f"vel_{r['id']}",
            "merchant": r["merchant"],
            "order_id": r["id"],
            "seq": cnt,
            "rolling_usd": round(rolling, 2),
            "dt_s": dt,
            "burst_ratio": burst,
        }
        if cnt % 25 == 0:
            yield VelocityState(count=cnt, rolling_usd=rolling, last_ts=last_ts)


# 14. Summary Value over orders
def portfolio_summary(rows: Iterator[dict]) -> dict:
    counts = {"approve": 0, "review": 0, "block": 0, "gateway_error": 0}
    total = 0
    score_sum = 0.0
    for r in rows:
        tr = r["triage"]
        if tr is None:
            continue
        total += 1
        counts[tr] = counts.get(tr, 0) + 1
        score_sum += r["fraud_score"] or 0.0
    return {
        "total": total,
        "counts": counts,
        "mean_fraud_score": round(score_sum / max(total, 1), 3),
    }


# 15. Summary Value over line_items
def line_item_summary(rows: Iterator[dict]) -> dict:
    n = 0
    high_risk = 0
    tot_usd = 0.0
    for r in rows:
        sc = r["item_risk"]
        if sc is None:
            continue
        n += 1
        tot_usd += r["unit_usd"] or 0.0
        if sc >= 35.0:
            high_risk += 1
    return {"line_items": n, "high_risk_items": high_risk, "total_unit_usd": round(tot_usd, 2)}


# 16. WIP single-use exploratory op
def exploratory_vip_audit(
    fraud_score: list[float], norm: list[dict], triage: list[str]
) -> list[str]:
    out = []
    for sc, nm, tr in zip(fraud_score, norm, triage):
        if nm["amount_usd"] >= 1500.0 and tr in ("block", "review"):
            out.append("VIP_HOLD")
        elif nm["amount_usd"] >= 1500.0:
            out.append("VIP_CLEAR")
        else:
            out.append("STD")
    return out


def rss_mib() -> dict:
    return {
        "self_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1),
        "children_mib": round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0, 1),
    }


def job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        """
        SELECT op,
               COUNT(*) AS n_calls,
               COALESCE(SUM(rows_in), 0) AS rows_in,
               COALESCE(SUM(rows_out), 0) AS rows_out,
               COALESCE(SUM(rows_cached), 0) AS rows_cached,
               ROUND(COALESCE(SUM(wait_s), 0.0), 3) AS wait_s,
               ROUND(COALESCE(SUM(worker_s), 0.0), 3) AS worker_s,
               ROUND(COALESCE(SUM(transfer_s), 0.0), 3) AS transfer_s
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    errs = p.sql(
        "SELECT op, error_type, COUNT(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op, error_type",
        [job_id],
    ).to_pylist()
    return {
        "total_calls": sum(int(c["n_calls"]) for c in calls),
        "ops_executed": len(calls),
        "calls_by_op": calls,
        "errors_summary": errs,
        "errors_total": sum(int(e["n"]) for e in errs),
    }


def main() -> None:
    report: dict = {"pipeline": "p2_fraud_triage_14ops", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p2_") as tmpdir:
        attempt_dir = Path(tmpdir) / "attempts"
        attempt_dir.mkdir(parents=True, exist_ok=True)

        # 1. Define & load
        t0 = time.perf_counter()
        p = fg.project("p2_fraud_triage", store=tmpdir)
        merchants = p.table("merchants", make_merchants(40))
        orders = p.table("orders", make_orders(3000, start=0))

        b64 = fg.Batch(max_items=64)

        # 15 distinct ops
        merchants["tier"] = fg.op(merchant_tier, name="merchant_tier")(
            merchants.chargeback_rate_bps, merchants.tenure_days, merchants.category
        )
        orders["norm"] = fg.op(normalize_order, name="normalize_order", batch=b64)(
            orders.amount_cents,
            orders.currency,
            orders.items_count,
            orders.country,
            orders.payment_method,
        )
        orders["parsed_pay"] = fg.op(parse_payment_payload, name="parse_payment_payload", batch=b64)(
            orders.pay_meta, orders.payment_method
        )
        orders["device_hash"] = fg.op(hash_device_features, name="hash_device_features", batch=b64)(
            orders.device_fp, orders.customer_id
        )
        orders["ip_intel"] = fg.op(enrich_ip_intel, name="enrich_ip_intel", concurrency=16)(
            orders.ip_addr, orders.country
        )
        orders["gw"] = fg.op(
            flaky_gateway_check, name="flaky_gateway_check", concurrency=16, retries=3
        )(orders.id, orders.amount_cents, str(attempt_dir))
        orders["geo_score"] = fg.op(geo_mismatch_score, name="geo_mismatch_score", batch=b64)(
            orders.norm, orders.ip_intel
        )
        orders["behav_score"] = fg.op(behavioral_score, name="behavioral_score", batch=b64)(
            orders.device_hash, orders.parsed_pay, orders.is_new_account
        )
        orders["fraud_score"] = fg.op(fraud_composite_v1, name="fraud_composite_score", batch=b64)(
            orders.geo_score, orders.behav_score, orders.gw, orders.norm
        )
        orders["triage"] = fg.op(triage_decision, name="triage_decision", batch=b64)(
            orders.fraud_score, orders.gw
        )

        line_items = p.table(
            "line_items",
            fg.op(expand_line_items, name="expand_line_items")(
                orders.id, orders.merchant, orders.skus_csv, orders.norm
            ),
        )
        line_items["item_risk"] = fg.op(score_line_item, name="score_line_item", batch=b64)(
            line_items.sku, line_items.unit_usd
        )

        velocity_events = p.table(
            "velocity_events",
            fg.op(merchant_velocity, name="merchant_velocity", by="merchant", resume="state")(
                orders
            ),
        )

        # 3 SQL views (row_view join, set_view GROUP BY, row_view filter)
        v_orders_enriched = p.view(
            "v_orders_enriched",
            """
            SELECT o._id, o.merchant, m.category, m.tier, o.fraud_score, o.triage
            FROM orders o
            JOIN merchants m ON o.merchant = m._id
            """,
        )
        v_merchant_rollup = p.view(
            "v_merchant_rollup",
            """
            SELECT merchant AS _id,
                   merchant,
                   COUNT(*) AS n_orders,
                   ROUND(AVG(fraud_score), 2) AS avg_fraud,
                   SUM(CASE WHEN triage = 'block' THEN 1 ELSE 0 END) AS blocked_cnt,
                   SUM(CASE WHEN triage = 'gateway_error' THEN 1 ELSE 0 END) AS gw_err_cnt
            FROM orders
            GROUP BY merchant
            """,
        )
        v_high_risk_queue = p.view(
            "v_high_risk_queue",
            """
            SELECT _id, merchant, customer_id, fraud_score, triage
            FROM orders
            WHERE triage IN ('block', 'review', 'gateway_error')
            """,
        )

        sum_orders_op = fg.op(portfolio_summary, name="portfolio_summary")
        sum_items_op = fg.op(line_item_summary, name="line_item_summary")
        port_val = sum_orders_op(orders)
        item_val = sum_items_op(line_items)

        t_def = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "define_and_load_3000_orders_15ops_3views",
                "wall_s": round(t_def, 4),
            }
        )

        # 2. Cold run
        all_targets = (
            merchants,
            orders,
            line_items,
            velocity_events,
            v_orders_enriched,
            v_merchant_rollup,
            v_high_risk_queue,
            port_val,
            item_val,
        )
        t0 = time.perf_counter()
        j_cold = p.run(*all_targets, name="cold_run").wait(170)
        t_cold = time.perf_counter() - t0

        t_get0 = time.perf_counter()
        pv1 = p.get(port_val)
        iv1 = p.get(item_val)
        t_get = time.perf_counter() - t_get0

        vel_cnt = p.sql(
            "SELECT COUNT(*) AS n FROM velocity_events WHERE burst_ratio IS NOT NULL"
        ).to_pylist()[0]["n"]
        enr_cnt = p.sql("SELECT COUNT(*) AS n FROM v_orders_enriched").to_pylist()[0]["n"]
        rol_cnt = p.sql("SELECT COUNT(*) AS n FROM v_merchant_rollup").to_pylist()[0]["n"]
        hrq_cnt = p.sql("SELECT COUNT(*) AS n FROM v_high_risk_queue").to_pylist()[0]["n"]
        transient_files = len(list(attempt_dir.glob("*.cnt")))

        report["phases"].append(
            {
                "phase": "cold_run",
                "status": j_cold.status,
                "wall_s": round(t_cold, 4),
                "orders_per_s": round(3000 / max(t_cold, 1e-6), 1),
                "p_get_s": round(t_get, 4),
                "portfolio_summary": pv1,
                "line_item_summary": iv1,
                "counts": {
                    "velocity_events": vel_cnt,
                    "v_orders_enriched": enr_cnt,
                    "v_merchant_rollup": rol_cnt,
                    "v_high_risk_queue": hrq_cnt,
                    "transient_retry_orders_recovered": transient_files,
                },
                **job_stats(p, j_cold.id),
            }
        )

        # 3. Warm cache-hit rerun
        t0 = time.perf_counter()
        j_warm = p.run(*all_targets, name="warm_rerun").wait(120)
        t_warm = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "warm_rerun",
                "status": j_warm.status,
                "wall_s": round(t_warm, 4),
                **job_stats(p, j_warm.id),
            }
        )

        # 4. Ad-hoc SQL (business query + fg.calls + fg.errors)
        t0 = time.perf_counter()
        top_merchants = p.sql(
            """
            SELECT merchant, n_orders, avg_fraud, blocked_cnt, gw_err_cnt
            FROM v_merchant_rollup
            ORDER BY avg_fraud DESC
            LIMIT 5
            """
        ).to_pylist()
        err_rows = p.sql(
            """
            SELECT op, _id, attempts, error_type, message
            FROM fg.errors
            WHERE job = $1
            ORDER BY _id
            """,
            [j_cold.id],
        ).to_pylist()
        call_rollup = p.sql(
            """
            SELECT op, COUNT(*) AS calls, SUM(rows_out) AS out_rows
            FROM fg.calls
            WHERE job = $1
            GROUP BY op
            ORDER BY calls DESC
            """,
            [j_cold.id],
        ).to_pylist()
        t_sql = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "adhoc_sql_business_plus_systables",
                "wall_s": round(t_sql, 4),
                "top_merchants": top_merchants[:3],
                "fg_errors_count": len(err_rows),
                "sample_fg_error": err_rows[0] if err_rows else None,
                "fg_calls_ops": len(call_rollup),
            }
        )

        # 5. Single-use exploratory op
        t0 = time.perf_counter()
        orders["vip_audit"] = fg.op(
            exploratory_vip_audit, name="exploratory_vip_audit", batch=b64
        )(orders.fraud_score, orders.norm, orders.triage)
        t_exp_def = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_exp = p.run(orders.vip_audit, name="exploratory_vip_audit").wait(120)
        t_exp_run = time.perf_counter() - t0
        vip_holds = p.sql(
            "SELECT vip_audit, COUNT(*) AS n FROM orders GROUP BY vip_audit ORDER BY n DESC"
        ).to_pylist()
        report["phases"].append(
            {
                "phase": "single_use_exploratory_op",
                "status": j_exp.status,
                "define_s": round(t_exp_def, 4),
                "wall_s": round(t_exp_run, 4),
                "orders_per_s": round(3000 / max(t_exp_run, 1e-6), 1),
                "vip_breakdown": vip_holds,
                **job_stats(p, j_exp.id),
            }
        )

        # 6. WIP overwrite middle op (fraud_composite_score -> v2) + rerun downstream
        t0 = time.perf_counter()
        orders["fraud_score"] = fg.op(
            fraud_composite_v2, name="fraud_composite_score", batch=b64
        )(orders.geo_score, orders.behav_score, orders.gw, orders.norm)
        orders["triage"] = fg.op(triage_decision, name="triage_decision", batch=b64)(
            orders.fraud_score, orders.gw
        )
        port_val_v2 = sum_orders_op(orders)
        t_ow_def = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_ow = p.run(
            orders.fraud_score,
            orders.triage,
            v_orders_enriched,
            v_merchant_rollup,
            v_high_risk_queue,
            port_val_v2,
            name="wip_overwrite_middle",
        ).wait(120)
        t_ow_run = time.perf_counter() - t0
        pv2 = p.get(port_val_v2)
        sql_triage_v2 = p.sql(
            "SELECT triage, COUNT(*) AS n FROM orders GROUP BY triage ORDER BY triage"
        ).to_pylist()
        report["phases"].append(
            {
                "phase": "wip_overwrite_middle_op",
                "status": j_ow.status,
                "define_s": round(t_ow_def, 4),
                "wall_s": round(t_ow_run, 4),
                "portfolio_summary_v2": pv2,
                "summary_changed_vs_v1": pv2 != pv1,
                "sql_triage_actual_v2": sql_triage_v2,
                **job_stats(p, j_ow.id),
            }
        )

        # 7. Incremental append 50 orders + update 5 existing orders + rerun full pipeline
        t0 = time.perf_counter()
        orders.append(make_orders(50, start=3000))
        for idx in range(5):
            orders.update(f"ord_{idx:05d}", amount_cents=299_900, country="NG")
        t_edit = time.perf_counter() - t0

        inc_targets = (
            merchants,
            orders,
            line_items,
            velocity_events,
            v_orders_enriched,
            v_merchant_rollup,
            v_high_risk_queue,
            port_val_v2,
            item_val,
        )
        t0 = time.perf_counter()
        j_inc = p.run(*inc_targets, name="incremental_append50_update5").wait(170)
        t_inc = time.perf_counter() - t0
        pv_inc = p.get(port_val_v2)
        iv_inc = p.get(item_val)
        vel_inc = p.sql(
            "SELECT COUNT(*) AS n FROM velocity_events WHERE burst_ratio IS NOT NULL"
        ).to_pylist()[0]["n"]
        report["phases"].append(
            {
                "phase": "incremental_append_50_update_5",
                "status": j_inc.status,
                "edit_s": round(t_edit, 4),
                "wall_s": round(t_inc, 4),
                "portfolio_summary_inc": pv_inc,
                "line_item_summary_inc": iv_inc,
                "velocity_events_inc": vel_inc,
                **job_stats(p, j_inc.id),
            }
        )

        report["peak_rss"] = rss_mib()

    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
