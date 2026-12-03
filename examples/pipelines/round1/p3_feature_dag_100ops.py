"""Pipeline 3: Mega DAG — 102-Op Multi-Stage Risk Feature Store & Rule DAG (600 orders).

Topology (102 distinct fg.op nodes + 2 SQL views):
- Stage 1 (24 ops, f01..f24): 4 parallel feature branches (Monetary, Geo/Net, Device/Session, Pay/Acct)
  * Includes 2 async ops (f10, f11, concurrency=16) with small simulated latency
  * Includes deliberate crash on 2 rows in f10_asn_reputation (retries=2 -> recorded in fg.errors)
  * Includes 2-3 KiB payload producers (f12, f18, f24)
- Stage 2 (32 ops, m01..m32): branch-level feature transforms & normalizations (m15 = mid-DAG overwrite target)
- Stage 3 (24 ops, x01..x24): cross-domain feature merges (x24 = ~3.5 KiB packed feature dict)
- Stage 4 (16 ops, r01..r16): fraud, compliance, ATO, and chargeback rule evaluators
- Stage 5 (6 ops, l01..l06): ensemble score, policy score, decision, ~2.5 KiB audit blob (l04 = leaf overwrite target),
  stream-reduce Value (l05), 1->N alerts expansion (l06)
- Plus 2 SQL views: v_decision_rollup (set_view GROUP BY) and v_flagged_orders (row_view)

Measures:
1. Table load & 102-op graph definition/hashing time
2. Cold p.run() time + p.get
3. Warm cache-hit p.run() time
4. Single-use ad-hoc p.sql(...) (business + fg.calls + fg.errors + fg.edges)
5. Overwriting 1 leaf op (l04) + rerun
6. Overwriting 1 mid-DAG op (m15) + rerun of affected downstream subgraph
7. Appending 20 new rows + incremental rerun of full 102-op DAG
"""

import asyncio
import hashlib
import json
import math
import random
import resource
import tempfile
import time
from collections.abc import Iterator

import fieldgraph as fg

FX = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067}
HIGH_RISK_CTRY = {"NG", "RU", "BR", "ID", "VN"}
CRASH_IDS = {"ord_00077", "ord_00333"}


def make_orders(n: int, start: int = 0, seed: int = 2026) -> list[dict]:
    rng = random.Random(seed + start)
    merchants = [f"m_{i:02d}" for i in range(25)]
    countries = ["US", "GB", "DE", "CA", "JP", "FR", "BR", "NG", "VN"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    uas = ["Chrome/128", "Safari/17", "Firefox/129", "MobileApp/4.2", "Headless/1.0"]
    domains = ["gmail.com", "outlook.com", "corp.io", "tempmail.xyz", "proton.me"]
    rows = []
    for i in range(start, start + n):
        cur = rng.choice(currencies)
        amt = rng.randint(500, 220_000)
        if cur == "JPY":
            amt *= 100
        # Include a realistic ~400B raw history list per row
        hist = [rng.randint(10, 5000) for _ in range(24)]
        rows.append(
            {
                "id": f"ord_{i:05d}",
                "order_ts": 1_730_000_000 + i * 29,
                "customer_id": f"c_{rng.randint(1, 300):04d}",
                "merchant": rng.choice(merchants),
                "country": rng.choice(countries),
                "currency": cur,
                "amount_cents": amt,
                "items_count": rng.randint(1, 9),
                "payment_method": rng.choice(methods),
                "ip_addr": f"{rng.randint(10,223)}.{rng.randint(0,255)}.{rng.randint(0,255)}.{rng.randint(1,254)}",
                "ua": rng.choice(uas),
                "screen_w": rng.choice([390, 768, 1280, 1440, 1920, 2560]),
                "cookie_days": rng.randint(0, 720),
                "session_clicks": rng.randint(1, 140),
                "acct_days": rng.randint(0, 1500),
                "email_domain": rng.choice(domains),
                "promo_uses": rng.randint(0, 6),
                "avs_ok": rng.random() > 0.15,
                "cvv_ok": rng.random() > 0.10,
                "bin_num": rng.randint(400000, 559999),
                "tz_delta_h": rng.randint(-6, 6),
                "hist_amts": hist,
            }
        )
    return rows


# ── STAGE 1: 24 Raw Feature Extractors (f01..f24) ───────────────────────────────
# Branch A: Monetary & Pricing (f01..f06)
def f01_usd_amount(amt: list[int], cur: list[str]) -> list[float]:
    return [round((a / 100.0) * FX.get(c, 1.0), 2) for a, c in zip(amt, cur)]

def f02_log_amount(amt: list[int]) -> list[float]:
    return [round(math.log1p(max(a, 0) / 100.0), 4) for a in amt]

def f03_unit_price(amt: list[int], cnt: list[int]) -> list[float]:
    return [round((a / 100.0) / max(c, 1), 2) for a, c in zip(amt, cnt)]

def f04_round_amount_flag(amt: list[int]) -> list[int]:
    return [1 if (a % 10000) == 0 else 0 for a in amt]

def f05_fx_spread_bps(cur: list[str]) -> list[float]:
    spread = {"USD": 0.0, "EUR": 12.0, "GBP": 15.0, "CAD": 20.0, "JPY": 28.0}
    return [spread.get(c, 35.0) for c in cur]

def f06_ticket_tier(amt: list[int]) -> list[int]:
    return [3 if a > 120000 else (2 if a > 40000 else 1) for a in amt]

# Branch B: Geo & Network (f07..f12)
def f07_ip_octet_class(ips: list[str]) -> list[int]:
    return [int(ip.split(".")[0]) // 32 for ip in ips]

def f08_country_risk_wt(ctrys: list[str]) -> list[float]:
    return [28.0 if c in HIGH_RISK_CTRY else 4.0 for c in ctrys]

def f09_tz_offset_delta(tz: list[int]) -> list[float]:
    return [float(abs(t)) * 3.5 for t in tz]

async def f10_asn_reputation(oid: str, ip: str) -> float:
    await asyncio.sleep(0.002)
    if oid in CRASH_IDS:
        raise ValueError(f"ASN_CORRUPT_PACKET for {oid}")
    h = hashlib.blake2b(ip.encode(), digest_size=2).digest()
    return round((int.from_bytes(h, "little") % 1000) / 10.0, 2)

async def f11_proxy_signal(ip: str, ctry: str) -> float:
    await asyncio.sleep(0.003)
    h = hashlib.blake2b(f"{ip}:{ctry}".encode(), digest_size=2).digest()
    return 1.0 if (h[0] % 7) == 0 else 0.0

def f12_geo_hash_vec(ips: list[str], ctrys: list[str]) -> list[list[float]]:
    # ~2.2 KiB per row (128 floats)
    out = []
    for ip, c in zip(ips, ctrys):
        d = hashlib.blake2b(f"{ip}|{c}".encode(), digest_size=32).digest()
        out.append([round(((d[j % 32] ^ (j * 7)) & 255) / 255.0, 4) for j in range(128)])
    return out

# Branch C: Device & Session (f13..f18)
def f13_ua_family(uas: list[str]) -> list[float]:
    w = {"Headless/1.0": 45.0, "MobileApp/4.2": 4.0, "Chrome/128": 8.0, "Safari/17": 6.0, "Firefox/129": 10.0}
    return [w.get(u, 15.0) for u in uas]

def f14_screen_bucket(ws: list[int]) -> list[int]:
    return [0 if w < 500 else (1 if w < 1400 else 2) for w in ws]

def f15_device_entropy(uas: list[str], ws: list[int]) -> list[float]:
    out = []
    for u, w in zip(uas, ws):
        s = f"{u}:{w}"
        out.append(round(len(set(s)) / max(len(s), 1) * 20.0, 3))
    return out

def f16_cookie_age_score(days: list[int]) -> list[float]:
    return [round(25.0 / (1.0 + d / 14.0), 3) for d in days]

def f17_session_velocity(clicks: list[int]) -> list[float]:
    return [round(min(c * 0.4, 40.0), 2) for c in clicks]

def f18_device_embed_vec(uas: list[str], clicks: list[int], days: list[int]) -> list[dict]:
    # ~3.0 KiB feature dict per row
    out = []
    for u, c, d in zip(uas, clicks, days):
        seed_b = hashlib.blake2b(f"{u}:{c}:{d}".encode(), digest_size=32).digest()
        emb = [round(((seed_b[k % 32] + k) % 200) / 200.0, 4) for k in range(160)]
        out.append({"ua": u, "emb": emb, "norm": round(sum(emb), 3)})
    return out

# Branch D: Payment & Account (f19..f24)
def f19_bin_issuer_risk(bins: list[int]) -> list[float]:
    return [round((b % 97) / 2.5, 2) for b in bins]

def f20_avs_cvv_matrix(avs: list[bool], cvv: list[bool]) -> list[float]:
    return [(0.0 if a else 18.0) + (0.0 if c else 24.0) for a, c in zip(avs, cvv)]

def f21_acct_age_decay(days: list[int]) -> list[float]:
    return [round(30.0 * math.exp(-d / 90.0), 3) for d in days]

def f22_email_domain_risk(doms: list[str]) -> list[float]:
    r = {"tempmail.xyz": 38.0, "proton.me": 14.0, "gmail.com": 5.0, "outlook.com": 6.0, "corp.io": 2.0}
    return [r.get(d, 10.0) for d in doms]

def f23_promo_abuse_sig(uses: list[int]) -> list[float]:
    return [float(u * u) * 1.5 for u in uses]

def f24_pay_history_profile(hists: list[list[int]], pm: list[str]) -> list[dict]:
    # ~2.4 KiB historical profile dict per row
    out = []
    for h, m in zip(hists, pm):
        avg = sum(h) / max(len(h), 1)
        mx = max(h) if h else 0
        deltas = [round((v - avg) / max(avg, 1.0), 4) for v in h]
        pad_profile = [round(math.sin(k * 0.2 + avg * 0.001), 4) for k in range(120)]
        out.append({"method": m, "avg": round(avg, 2), "max": mx, "deltas": deltas, "curve": pad_profile})
    return out


# ── STAGE 2: 32 Branch Mid-Level Transforms (m01..m32) ──────────────────────────
# Monetary branch (m01..m08)
def m01_usd_z(u: list[float], l: list[float]) -> list[float]:
    return [round((a - 500.0) / 300.0 + b * 0.2, 4) for a, b in zip(u, l)]

def m02_unit_ratio(u: list[float], up: list[float]) -> list[float]:
    return [round(up_i / max(u_i, 1.0), 4) for u_i, up_i in zip(u, up)]

def m03_round_tier(rf: list[int], tt: list[int]) -> list[float]:
    return [float(r * 12 + t * 5) for r, t in zip(rf, tt)]

def m04_fx_usd_cost(u: list[float], sp: list[float]) -> list[float]:
    return [round(u_i * sp_i / 10000.0, 4) for u_i, sp_i in zip(u, sp)]

def m05_log_sq(l: list[float]) -> list[float]:
    return [round(x * x, 4) for x in l]

def m06_amt_cap(u: list[float]) -> list[float]:
    return [min(x / 20.0, 50.0) for x in u]

def m07_tier_spread(tt: list[int], sp: list[float]) -> list[float]:
    return [round(t * 4.0 + s * 0.3, 3) for t, s in zip(tt, sp)]

def m08_mon_composite(m1: list[float], m3: list[float], m6: list[float]) -> list[float]:
    return [round(max(0.0, a * 4.0 + b * 0.6 + c * 0.5), 3) for a, b, c in zip(m1, m3, m6)]

# Geo/Network branch (m09..m16) — handles None from f10 crashes!
def m09_ip_ctry(oc: list[int], cw: list[float]) -> list[float]:
    return [round(o * 2.5 + c, 3) for o, c in zip(oc, cw)]

def m10_asn_clean(asn: list[float | None], cw: list[float]) -> list[float]:
    return [round((50.0 if a is None else a) * 0.5 + c * 0.5, 3) for a, c in zip(asn, cw)]

def m11_proxy_tz(pr: list[float], tz: list[float]) -> list[float]:
    return [round(p * 30.0 + t, 3) for p, t in zip(pr, tz)]

def m12_geo_vec_l1(gv: list[list[float]]) -> list[float]:
    return [round(sum(v) / max(len(v), 1) * 40.0, 3) for v in gv]

def m13_geo_vec_max(gv: list[list[float]]) -> list[float]:
    return [round(max(v) * 20.0, 3) for v in gv]

def m14_asn_proxy(asn: list[float | None], pr: list[float]) -> list[float]:
    return [round((80.0 if a is None else a) * (1.0 + p * 0.5), 3) for a, p in zip(asn, pr)]

def m15_geo_composite_v1(m9: list[float], m10: list[float], m11: list[float], m12: list[float]) -> list[float]:
    return [round(0.3 * a + 0.3 * b + 0.25 * c + 0.15 * d, 3) for a, b, c, d in zip(m9, m10, m11, m12)]

def m15_geo_composite_v2(m9: list[float], m10: list[float], m11: list[float], m12: list[float]) -> list[float]:
    # WIP mid-DAG overwrite: heavier proxy/tz & asn weight
    return [round(0.2 * a + 0.4 * b + 0.35 * c + 0.05 * d + 5.0, 3) for a, b, c, d in zip(m9, m10, m11, m12)]

def m16_geo_alert_flag(m14: list[float], m15: list[float]) -> list[int]:
    return [1 if (a > 60.0 or b > 35.0) else 0 for a, b in zip(m14, m15)]

# Device/Session branch (m17..m24)
def m17_ua_screen(ua: list[float], sb: list[int]) -> list[float]:
    return [round(u + (8.0 if s == 0 else 0.0), 3) for u, s in zip(ua, sb)]

def m18_ent_cookie(en: list[float], ck: list[float]) -> list[float]:
    return [round(e * 0.7 + c * 1.1, 3) for e, c in zip(en, ck)]

def m19_vel_cookie(vl: list[float], ck: list[float]) -> list[float]:
    return [round(v * 0.6 + c * 0.8, 3) for v, c in zip(vl, ck)]

def m20_emb_energy(em: list[dict]) -> list[float]:
    return [round(e["norm"] / 5.0, 3) for e in em]

def m21_emb_head(em: list[dict]) -> list[float]:
    return [round(sum(e["emb"][:16]), 3) for e in em]

def m22_ua_vel(ua: list[float], vl: list[float]) -> list[float]:
    return [round(0.5 * u + 0.5 * v, 3) for u, v in zip(ua, vl)]

def m23_dev_composite(m17: list[float], m18: list[float], m20: list[float]) -> list[float]:
    return [round(0.4 * a + 0.4 * b + 0.2 * c, 3) for a, b, c in zip(m17, m18, m20)]

def m24_device_pack(em: list[dict], m23: list[float]) -> list[dict]:
    # ~3.2 KiB packed device payload
    return [{"score": s, "ua": e["ua"], "emb": e["emb"]} for e, s in zip(em, m23)]

# Payment/Account branch (m25..m32)
def m25_bin_avs(bn: list[float], ac: list[float]) -> list[float]:
    return [round(b * 0.6 + a * 0.9, 3) for b, a in zip(bn, ac)]

def m26_acct_email(ad: list[float], em: list[float]) -> list[float]:
    return [round(a * 0.8 + e * 0.7, 3) for a, e in zip(ad, em)]

def m27_promo_acct(pr: list[float], ad: list[float]) -> list[float]:
    return [round(p * 0.5 + a * 0.6, 3) for p, a in zip(pr, ad)]

def m28_hist_avg_sig(hp: list[dict]) -> list[float]:
    return [round(min(h["avg"] / 100.0, 40.0), 3) for h in hp]

def m29_hist_spike(hp: list[dict]) -> list[float]:
    return [round(h["max"] / max(h["avg"], 1.0) * 5.0, 3) for h in hp]

def m30_crypto_avs(hp: list[dict], ac: list[float]) -> list[float]:
    return [round((18.0 if h["method"] == "crypto" else 0.0) + a, 3) for h, a in zip(hp, ac)]

def m31_pay_composite(m25: list[float], m26: list[float], m29: list[float]) -> list[float]:
    return [round(0.45 * a + 0.35 * b + 0.20 * c, 3) for a, b, c in zip(m25, m26, m29)]

def m32_pay_flag(m30: list[float], m31: list[float]) -> list[int]:
    return [1 if (a > 30.0 or b > 32.0) else 0 for a, b in zip(m30, m31)]


# ── STAGE 3: 24 Cross-Domain Merges (x01..x24) ──────────────────────────────────
def x01_mon_dev(m8: list[float], m23: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m8, m23)]

def x02_mon_pay(m8: list[float], m31: list[float]) -> list[float]:
    return [round(0.4 * a + 0.6 * b, 3) for a, b in zip(m8, m31)]

def x03_dev_pay(m23: list[float], m31: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m23, m31)]

def x04_usd_hist(m2: list[float], m28: list[float]) -> list[float]:
    return [round(a * 10.0 + b * 0.5, 3) for a, b in zip(m2, m28)]

def x05_mon_geo(m8: list[float], m15: list[float]) -> list[float]:
    return [round(0.45 * a + 0.55 * b, 3) for a, b in zip(m8, m15)]

def x06_geo_dev(m15: list[float], m23: list[float]) -> list[float]:
    return [round(0.55 * a + 0.45 * b, 3) for a, b in zip(m15, m23)]

def x07_geo_pay(m15: list[float], m31: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m15, m31)]

def x08_geo_flag_pay(m16: list[int], m32: list[int]) -> list[int]:
    return [a + b for a, b in zip(m16, m32)]

def x09_fx_geo(m4: list[float], m9: list[float]) -> list[float]:
    return [round(a * 5.0 + b * 0.5, 3) for a, b in zip(m4, m9)]

def x10_log_ent(m5: list[float], m18: list[float]) -> list[float]:
    return [round(a * 0.4 + b * 0.6, 3) for a, b in zip(m5, m18)]

def x11_vel_promo(m19: list[float], m27: list[float]) -> list[float]:
    return [round(a * 0.5 + b * 0.5, 3) for a, b in zip(m19, m27)]

def x12_bin_ua(m25: list[float], m17: list[float]) -> list[float]:
    return [round(a * 0.6 + b * 0.4, 3) for a, b in zip(m25, m17)]

def x13_tier_acct(m7: list[float], m26: list[float]) -> list[float]:
    return [round(a * 0.4 + b * 0.6, 3) for a, b in zip(m7, m26)]

def x14_emb_hist(m21: list[float], m29: list[float]) -> list[float]:
    return [round(a * 0.5 + b * 0.5, 3) for a, b in zip(m21, m29)]

def x15_geo_vel(m11: list[float], m22: list[float]) -> list[float]:
    return [round(a * 0.55 + b * 0.45, 3) for a, b in zip(m11, m22)]

def x16_crypto_geo(m30: list[float], m13: list[float]) -> list[float]:
    return [round(a * 0.7 + b * 0.3, 3) for a, b in zip(m30, m13)]

def x17_quad_a(x1: list[float], x2: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x1, x2)]

def x18_quad_b(x3: list[float], x4: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x3, x4)]

def x19_quad_c(x5: list[float], x6: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x5, x6)]

def x20_quad_d(x7: list[float], x9: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x7, x9)]

def x21_quad_e(x10: list[float], x11: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x10, x11)]

def x22_quad_f(x12: list[float], x13: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x12, x13)]

def x23_quad_g(x14: list[float], x15: list[float], x16: list[float]) -> list[float]:
    return [round((a + b + c) / 3.0, 3) for a, b, c in zip(x14, x15, x16)]

def x24_full_feature_pack(
    dp: list[dict], x17: list[float], x19: list[float], x23: list[float]
) -> list[dict]:
    # ~3.6 KiB combined feature pack per row
    return [
        {"ua": d["ua"], "s_a": a, "s_c": c, "s_g": g, "emb": d["emb"]}
        for d, a, c, g in zip(dp, x17, x19, x23)
    ]


# ── STAGE 4: 16 Rule Engine Evaluators (r01..r16) ───────────────────────────────
def r01_high_ticket_dev(x17: list[float]) -> list[float]:
    return [round(min(v * 1.1, 100.0), 2) for v in x17]

def r02_ato_signal(x18: list[float]) -> list[float]:
    return [round(min(v * 1.05, 100.0), 2) for v in x18]

def r03_card_testing(x21: list[float]) -> list[float]:
    return [round(min(v * 1.15, 100.0), 2) for v in x21]

def r04_bin_velocity(x22: list[float]) -> list[float]:
    return [round(min(v * 1.0, 100.0), 2) for v in x22]

def r05_geo_anomaly(x19: list[float]) -> list[float]:
    return [round(min(v * 1.2, 100.0), 2) for v in x19]

def r06_cross_border_pay(x20: list[float]) -> list[float]:
    return [round(min(v * 1.1, 100.0), 2) for v in x20]

def r07_dual_flag_rule(x8: list[int], x19: list[float]) -> list[float]:
    return [round(f * 25.0 + v * 0.5, 2) for f, v in zip(x8, x19)]

def r08_crypto_burst(x23: list[float]) -> list[float]:
    return [round(min(v * 1.1, 100.0), 2) for v in x23]

def r09_policy_mon(x1: list[float], x2: list[float]) -> list[float]:
    return [round(max(a, b), 2) for a, b in zip(x1, x2)]

def r10_policy_dev(x3: list[float], x10: list[float]) -> list[float]:
    return [round(max(a, b), 2) for a, b in zip(x3, x10)]

def r11_policy_promo(x11: list[float], x14: list[float]) -> list[float]:
    return [round(0.6 * a + 0.4 * b, 2) for a, b in zip(x11, x14)]

def r12_policy_issuer(x12: list[float], x13: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x12, x13)]

def r13_policy_net(x15: list[float], x16: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x15, x16)]

def r14_policy_hist(x4: list[float], x9: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x4, x9)]

def r15_policy_geo_strict(x5: list[float], x7: list[float]) -> list[float]:
    return [round(0.55 * a + 0.45 * b, 2) for a, b in zip(x5, x7)]

def r16_policy_pack_check(pk: list[dict]) -> list[float]:
    return [round((p["s_a"] + p["s_c"] + p["s_g"]) / 3.0, 2) for p in pk]


# ── STAGE 5: 6 Final / Leaf Ops (l01..l06) ──────────────────────────────────────
def l01_ensemble_score(
    r1: list[float], r2: list[float], r3: list[float], r4: list[float],
    r5: list[float], r6: list[float], r7: list[float], r8: list[float],
) -> list[float]:
    return [
        round(min((a + b + c + d + e + f + g + h) / 8.0, 100.0), 2)
        for a, b, c, d, e, f, g, h in zip(r1, r2, r3, r4, r5, r6, r7, r8)
    ]

def l02_policy_score(
    r9: list[float], r10: list[float], r11: list[float], r12: list[float],
    r13: list[float], r14: list[float], r15: list[float], r16: list[float],
) -> list[float]:
    return [
        round(min((a + b + c + d + e + f + g + h) / 8.0, 100.0), 2)
        for a, b, c, d, e, f, g, h in zip(r9, r10, r11, r12, r13, r14, r15, r16)
    ]

def l03_final_decision(ens: list[float], pol: list[float]) -> list[str]:
    out = []
    for e, p in zip(ens, pol):
        comb = 0.55 * e + 0.45 * p
        if comb >= 42.0:
            out.append("block")
        elif comb >= 28.0:
            out.append("review")
        else:
            out.append("approve")
    return out

def l04_audit_reason_v1(
    ens: list[float], pol: list[float], dec: list[str], pk: list[dict]
) -> list[dict]:
    # ~2.6 KiB audit blob per row (leaf overwrite target)
    return [
        {
            "version": "v1",
            "decision": d,
            "ens": e,
            "pol": p,
            "ua": k["ua"],
            "top_emb": k["emb"][:96],
        }
        for e, p, d, k in zip(ens, pol, dec, pk)
    ]

def l04_audit_reason_v2(
    ens: list[float], pol: list[float], dec: list[str], pk: list[dict]
) -> list[dict]:
    # Leaf overwrite v2: adds risk margin and delta
    return [
        {
            "version": "v2",
            "decision": d,
            "ens": e,
            "pol": p,
            "margin": round(0.55 * e + 0.45 * p - 28.0, 2),
            "ua": k["ua"],
            "top_emb": k["emb"][:96],
        }
        for e, p, d, k in zip(ens, pol, dec, pk)
    ]

def l05_portfolio_value(rows: Iterator[dict]) -> dict:
    counts = {"approve": 0, "review": 0, "block": 0}
    n = 0
    tot = 0.0
    for r in rows:
        d = r["l03"]
        if d is None:
            continue
        n += 1
        counts[d] = counts.get(d, 0) + 1
        tot += r["l01"] or 0.0
    return {"rows": n, "counts": counts, "mean_ens": round(tot / max(n, 1), 3)}

def l06_high_risk_alerts(oid: str, merchant: str, dec: str, ens: float) -> Iterator[dict]:
    if dec in ("block", "review"):
        yield {"id": f"al_{oid}", "order_id": oid, "merchant": merchant, "decision": dec, "score": ens}


def rss_mib() -> dict:
    return {
        "self_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1),
        "children_mib": round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0, 1),
    }


def job_summary(p: fg.Project, job_id: str) -> dict:
    row = p.sql(
        """
        SELECT COUNT(DISTINCT op) AS ops_ran,
               COUNT(*) AS total_calls,
               COALESCE(SUM(rows_in), 0) AS total_rows_in,
               COALESCE(SUM(rows_out), 0) AS total_rows_out,
               COALESCE(SUM(rows_cached), 0) AS total_rows_cached,
               ROUND(COALESCE(SUM(worker_s), 0.0), 3) AS sum_worker_s
        FROM fg.calls
        WHERE job = $1
        """,
        [job_id],
    ).to_pylist()[0]
    slowest = p.sql(
        """
        SELECT op, COUNT(*) AS calls, ROUND(COALESCE(SUM(worker_s), 0.0), 3) AS worker_s
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY worker_s DESC
        LIMIT 5
        """,
        [job_id],
    ).to_pylist()
    errs = p.sql(
        "SELECT op, COUNT(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op",
        [job_id],
    ).to_pylist()
    return {**row, "slowest_ops": slowest, "errors": errs}


def main() -> None:
    report: dict = {"pipeline": "p3_feature_dag_100ops", "op_count": 102, "rows": 600, "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p3_") as tmpdir:
        # 1. Load & define 102-op DAG
        t0 = time.perf_counter()
        p = fg.project("p3_feature_dag", store=tmpdir)
        orders = p.table("orders", make_orders(600, start=0))
        t_load = time.perf_counter() - t0

        t1 = time.perf_counter()
        b64 = fg.Batch(max_items=64)
        def bop(fn, nm=None):
            return fg.op(fn, name=nm or fn.__name__, batch=b64)

        # Stage 1 (24 ops)
        orders["f01"] = bop(f01_usd_amount)(orders.amount_cents, orders.currency)
        orders["f02"] = bop(f02_log_amount)(orders.amount_cents)
        orders["f03"] = bop(f03_unit_price)(orders.amount_cents, orders.items_count)
        orders["f04"] = bop(f04_round_amount_flag)(orders.amount_cents)
        orders["f05"] = bop(f05_fx_spread_bps)(orders.currency)
        orders["f06"] = bop(f06_ticket_tier)(orders.amount_cents)

        orders["f07"] = bop(f07_ip_octet_class)(orders.ip_addr)
        orders["f08"] = bop(f08_country_risk_wt)(orders.country)
        orders["f09"] = bop(f09_tz_offset_delta)(orders.tz_delta_h)
        orders["f10"] = fg.op(f10_asn_reputation, name="f10_asn_reputation", concurrency=16, retries=2)(
            orders.id, orders.ip_addr
        )
        orders["f11"] = fg.op(f11_proxy_signal, name="f11_proxy_signal", concurrency=16)(
            orders.ip_addr, orders.country
        )
        orders["f12"] = bop(f12_geo_hash_vec)(orders.ip_addr, orders.country)

        orders["f13"] = bop(f13_ua_family)(orders.ua)
        orders["f14"] = bop(f14_screen_bucket)(orders.screen_w)
        orders["f15"] = bop(f15_device_entropy)(orders.ua, orders.screen_w)
        orders["f16"] = bop(f16_cookie_age_score)(orders.cookie_days)
        orders["f17"] = bop(f17_session_velocity)(orders.session_clicks)
        orders["f18"] = bop(f18_device_embed_vec)(orders.ua, orders.session_clicks, orders.cookie_days)

        orders["f19"] = bop(f19_bin_issuer_risk)(orders.bin_num)
        orders["f20"] = bop(f20_avs_cvv_matrix)(orders.avs_ok, orders.cvv_ok)
        orders["f21"] = bop(f21_acct_age_decay)(orders.acct_days)
        orders["f22"] = bop(f22_email_domain_risk)(orders.email_domain)
        orders["f23"] = bop(f23_promo_abuse_sig)(orders.promo_uses)
        orders["f24"] = bop(f24_pay_history_profile)(orders.hist_amts, orders.payment_method)

        # Stage 2 (32 ops)
        orders["m01"] = bop(m01_usd_z)(orders.f01, orders.f02)
        orders["m02"] = bop(m02_unit_ratio)(orders.f01, orders.f03)
        orders["m03"] = bop(m03_round_tier)(orders.f04, orders.f06)
        orders["m04"] = bop(m04_fx_usd_cost)(orders.f01, orders.f05)
        orders["m05"] = bop(m05_log_sq)(orders.f02)
        orders["m06"] = bop(m06_amt_cap)(orders.f01)
        orders["m07"] = bop(m07_tier_spread)(orders.f06, orders.f05)
        orders["m08"] = bop(m08_mon_composite)(orders.m01, orders.m03, orders.m06)

        orders["m09"] = bop(m09_ip_ctry)(orders.f07, orders.f08)
        orders["m10"] = bop(m10_asn_clean)(orders.f10, orders.f08)
        orders["m11"] = bop(m11_proxy_tz)(orders.f11, orders.f09)
        orders["m12"] = bop(m12_geo_vec_l1)(orders.f12)
        orders["m13"] = bop(m13_geo_vec_max)(orders.f12)
        orders["m14"] = bop(m14_asn_proxy)(orders.f10, orders.f11)
        orders["m15"] = bop(m15_geo_composite_v1, "m15_geo_composite")(
            orders.m09, orders.m10, orders.m11, orders.m12
        )
        orders["m16"] = bop(m16_geo_alert_flag)(orders.m14, orders.m15)

        orders["m17"] = bop(m17_ua_screen)(orders.f13, orders.f14)
        orders["m18"] = bop(m18_ent_cookie)(orders.f15, orders.f16)
        orders["m19"] = bop(m19_vel_cookie)(orders.f17, orders.f16)
        orders["m20"] = bop(m20_emb_energy)(orders.f18)
        orders["m21"] = bop(m21_emb_head)(orders.f18)
        orders["m22"] = bop(m22_ua_vel)(orders.f13, orders.f17)
        orders["m23"] = bop(m23_dev_composite)(orders.m17, orders.m18, orders.m20)
        orders["m24"] = bop(m24_device_pack)(orders.f18, orders.m23)

        orders["m25"] = bop(m25_bin_avs)(orders.f19, orders.f20)
        orders["m26"] = bop(m26_acct_email)(orders.f21, orders.f22)
        orders["m27"] = bop(m27_promo_acct)(orders.f23, orders.f21)
        orders["m28"] = bop(m28_hist_avg_sig)(orders.f24)
        orders["m29"] = bop(m29_hist_spike)(orders.f24)
        orders["m30"] = bop(m30_crypto_avs)(orders.f24, orders.f20)
        orders["m31"] = bop(m31_pay_composite)(orders.m25, orders.m26, orders.m29)
        orders["m32"] = bop(m32_pay_flag)(orders.m30, orders.m31)

        # Stage 3 (24 ops)
        orders["x01"] = bop(x01_mon_dev)(orders.m08, orders.m23)
        orders["x02"] = bop(x02_mon_pay)(orders.m08, orders.m31)
        orders["x03"] = bop(x03_dev_pay)(orders.m23, orders.m31)
        orders["x04"] = bop(x04_usd_hist)(orders.m02, orders.m28)
        orders["x05"] = bop(x05_mon_geo)(orders.m08, orders.m15)
        orders["x06"] = bop(x06_geo_dev)(orders.m15, orders.m23)
        orders["x07"] = bop(x07_geo_pay)(orders.m15, orders.m31)
        orders["x08"] = bop(x08_geo_flag_pay)(orders.m16, orders.m32)
        orders["x09"] = bop(x09_fx_geo)(orders.m04, orders.m09)
        orders["x10"] = bop(x10_log_ent)(orders.m05, orders.m18)
        orders["x11"] = bop(x11_vel_promo)(orders.m19, orders.m27)
        orders["x12"] = bop(x12_bin_ua)(orders.m25, orders.m17)
        orders["x13"] = bop(x13_tier_acct)(orders.m07, orders.m26)
        orders["x14"] = bop(x14_emb_hist)(orders.m21, orders.m29)
        orders["x15"] = bop(x15_geo_vel)(orders.m11, orders.m22)
        orders["x16"] = bop(x16_crypto_geo)(orders.m30, orders.m13)
        orders["x17"] = bop(x17_quad_a)(orders.x01, orders.x02)
        orders["x18"] = bop(x18_quad_b)(orders.x03, orders.x04)
        orders["x19"] = bop(x19_quad_c)(orders.x05, orders.x06)
        orders["x20"] = bop(x20_quad_d)(orders.x07, orders.x09)
        orders["x21"] = bop(x21_quad_e)(orders.x10, orders.x11)
        orders["x22"] = bop(x22_quad_f)(orders.x12, orders.x13)
        orders["x23"] = bop(x23_quad_g)(orders.x14, orders.x15, orders.x16)
        orders["x24"] = bop(x24_full_feature_pack)(orders.m24, orders.x17, orders.x19, orders.x23)

        # Stage 4 (16 ops)
        orders["r01"] = bop(r01_high_ticket_dev)(orders.x17)
        orders["r02"] = bop(r02_ato_signal)(orders.x18)
        orders["r03"] = bop(r03_card_testing)(orders.x21)
        orders["r04"] = bop(r04_bin_velocity)(orders.x22)
        orders["r05"] = bop(r05_geo_anomaly)(orders.x19)
        orders["r06"] = bop(r06_cross_border_pay)(orders.x20)
        orders["r07"] = bop(r07_dual_flag_rule)(orders.x08, orders.x19)
        orders["r08"] = bop(r08_crypto_burst)(orders.x23)
        orders["r09"] = bop(r09_policy_mon)(orders.x01, orders.x02)
        orders["r10"] = bop(r10_policy_dev)(orders.x03, orders.x10)
        orders["r11"] = bop(r11_policy_promo)(orders.x11, orders.x14)
        orders["r12"] = bop(r12_policy_issuer)(orders.x12, orders.x13)
        orders["r13"] = bop(r13_policy_net)(orders.x15, orders.x16)
        orders["r14"] = bop(r14_policy_hist)(orders.x04, orders.x09)
        orders["r15"] = bop(r15_policy_geo_strict)(orders.x05, orders.x07)
        orders["r16"] = bop(r16_policy_pack_check)(orders.x24)

        # Stage 5 (6 ops)
        orders["l01"] = bop(l01_ensemble_score)(
            orders.r01, orders.r02, orders.r03, orders.r04,
            orders.r05, orders.r06, orders.r07, orders.r08,
        )
        orders["l02"] = bop(l02_policy_score)(
            orders.r09, orders.r10, orders.r11, orders.r12,
            orders.r13, orders.r14, orders.r15, orders.r16,
        )
        orders["l03"] = bop(l03_final_decision)(orders.l01, orders.l02)
        orders["l04"] = bop(l04_audit_reason_v1, "l04_audit_reason_blob")(
            orders.l01, orders.l02, orders.l03, orders.x24
        )
        l05_op = fg.op(l05_portfolio_value, name="l05_portfolio_value")
        l05_val = l05_op(orders)
        alerts = p.table(
            "alerts",
            fg.op(l06_high_risk_alerts, name="l06_high_risk_alerts")(
                orders.id, orders.merchant, orders.l03, orders.l01
            ),
        )

        # 2 SQL Views
        v_decision_rollup = p.view(
            "v_decision_rollup",
            """
            SELECT COALESCE(l03, 'null') AS _id,
                   l03 AS decision,
                   COUNT(*) AS n_orders,
                   ROUND(AVG(l01), 2) AS avg_ens
            FROM orders
            GROUP BY l03
            """,
        )
        v_flagged_orders = p.view(
            "v_flagged_orders",
            """
            SELECT _id, merchant, l01 AS ens_score, l02 AS pol_score, l03 AS decision
            FROM orders
            WHERE l03 IN ('block', 'review')
            """,
        )
        t_wire = time.perf_counter() - t1

        report["phases"].append(
            {
                "phase": "define_and_hash_102ops",
                "load_table_s": round(t_load, 4),
                "define_and_wire_s": round(t_wire, 4),
                "wall_s": round(t_load + t_wire, 4),
            }
        )

        # 2. Cold run
        full_targets = (orders, alerts, v_decision_rollup, v_flagged_orders, l05_val)
        t0 = time.perf_counter()
        j_cold = p.run(*full_targets, name="cold_102ops").wait(170)
        t_cold = time.perf_counter() - t0
        t_get0 = time.perf_counter()
        val_cold = p.get(l05_val)
        sample_blob = p.get(orders.l04)[0]
        t_get = time.perf_counter() - t_get0
        alerts_cnt = p.sql("SELECT COUNT(*) AS n FROM alerts").to_pylist()[0]["n"]
        flagged_cnt = p.sql("SELECT COUNT(*) AS n FROM v_flagged_orders").to_pylist()[0]["n"]
        report["phases"].append(
            {
                "phase": "cold_run",
                "status": j_cold.status,
                "wall_s": round(t_cold, 4),
                "rows_per_s": round(600 / max(t_cold, 1e-6), 1),
                "p_get_s": round(t_get, 4),
                "portfolio_value": val_cold,
                "alerts_count": alerts_cnt,
                "flagged_view_count": flagged_cnt,
                "sample_blob_bytes": len(json.dumps(sample_blob)),
                **job_summary(p, j_cold.id),
            }
        )

        # 3. Warm cache-hit rerun
        t0 = time.perf_counter()
        j_warm = p.run(*full_targets, name="warm_102ops").wait(120)
        t_warm = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "warm_rerun",
                "status": j_warm.status,
                "wall_s": round(t_warm, 4),
                **job_summary(p, j_warm.id),
            }
        )

        # 4. Ad-hoc SQL (business + system tables)
        t0 = time.perf_counter()
        rollup = p.sql("SELECT decision, n_orders, avg_ens FROM v_decision_rollup ORDER BY n_orders DESC").to_pylist()
        edge_cnt = p.sql("SELECT COUNT(*) AS n FROM fg.edges WHERE job = $1", [j_cold.id]).to_pylist()[0]["n"]
        err_rows = p.sql("SELECT op, _id, attempts, message FROM fg.errors WHERE job = $1", [j_cold.id]).to_pylist()
        t_sql = time.perf_counter() - t0
        report["phases"].append(
            {
                "phase": "adhoc_sql",
                "wall_s": round(t_sql, 4),
                "decision_rollup": rollup,
                "fg_edges_count": edge_cnt,
                "fg_errors": err_rows,
            }
        )

        # 5. Overwrite 1 leaf op (l04_audit_reason_blob) + rerun
        t0 = time.perf_counter()
        orders["l04"] = bop(l04_audit_reason_v2, "l04_audit_reason_blob")(
            orders.l01, orders.l02, orders.l03, orders.x24
        )
        t_ldef = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_leaf = p.run(orders.l04, name="overwrite_1_leaf").wait(120)
        t_lrun = time.perf_counter() - t0
        b_v2 = p.get(orders.l04)[0]
        report["phases"].append(
            {
                "phase": "overwrite_1_leaf_op",
                "status": j_leaf.status,
                "define_s": round(t_ldef, 4),
                "wall_s": round(t_lrun, 4),
                "leaf_version": b_v2.get("version") if b_v2 else None,
                **job_summary(p, j_leaf.id),
            }
        )

        # 6. Overwrite 1 mid-DAG op (m15_geo_composite -> v2) + rerun downstream slice
        t0 = time.perf_counter()
        orders["m15"] = bop(m15_geo_composite_v2, "m15_geo_composite")(
            orders.m09, orders.m10, orders.m11, orders.m12
        )
        # Re-run ONLY m15 + its downstream consumers (18 ops + 2 views + alerts + value)
        mid_targets = (
            orders.m15, orders.m16,
            orders.x05, orders.x06, orders.x07, orders.x08,
            orders.x19, orders.x20, orders.x24,
            orders.r05, orders.r06, orders.r07, orders.r15, orders.r16,
            orders.l01, orders.l02, orders.l03, orders.l04,
            alerts, v_decision_rollup, v_flagged_orders, l05_val,
        )
        t_mdef = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_mid = p.run(*mid_targets, name="overwrite_1_mid_dag").wait(120)
        t_mrun = time.perf_counter() - t0
        rollup_after_mid = p.sql(
            "SELECT decision, n_orders, avg_ens FROM v_decision_rollup ORDER BY n_orders DESC"
        ).to_pylist()
        report["phases"].append(
            {
                "phase": "overwrite_1_mid_dag_op",
                "status": j_mid.status,
                "define_s": round(t_mdef, 4),
                "wall_s": round(t_mrun, 4),
                "rollup_after_mid": rollup_after_mid,
                "rollup_changed": rollup_after_mid != rollup,
                **job_summary(p, j_mid.id),
            }
        )

        # 7. Append 20 rows + incremental rerun of full 102-op DAG
        t0 = time.perf_counter()
        orders.append(make_orders(20, start=600))
        t_app = time.perf_counter() - t0
        t0 = time.perf_counter()
        j_inc = p.run(*full_targets, name="append_20_full_102ops").wait(170)
        t_inc = time.perf_counter() - t0
        rollup_inc = p.sql(
            "SELECT decision, n_orders, avg_ens FROM v_decision_rollup ORDER BY n_orders DESC"
        ).to_pylist()
        alerts_inc = p.sql("SELECT COUNT(*) AS n FROM alerts").to_pylist()[0]["n"]
        report["phases"].append(
            {
                "phase": "append_20_and_rerun",
                "status": j_inc.status,
                "append_s": round(t_app, 4),
                "wall_s": round(t_inc, 4),
                "rollup_inc": rollup_inc,
                "alerts_inc": alerts_inc,
                **job_summary(p, j_inc.id),
            }
        )

        report["peak_rss"] = rss_mib()

    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
