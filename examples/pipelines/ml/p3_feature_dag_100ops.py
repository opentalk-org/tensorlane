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
import pathlib
import random
import resource
import tempfile
import time
from collections.abc import Iterator
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))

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

class DeviceEmbedVec(TypedDict):
    ua: str
    emb: list[float]
    norm: float


class PayHistoryProfile(TypedDict):
    method: str
    avg: float
    max: int
    deltas: list[float]
    curve: list[float]


class DevicePack(TypedDict):
    score: float
    ua: str
    emb: list[float]


class FullFeaturePack(TypedDict):
    ua: str
    s_a: float
    s_c: float
    s_g: float
    emb: list[float]


class AuditReasonV1(TypedDict):
    version: str
    decision: str
    ens: float
    pol: float
    ua: str
    top_emb: list[float]


class AuditReasonV2(TypedDict):
    version: str
    decision: str
    ens: float
    pol: float
    margin: float
    ua: str
    top_emb: list[float]


class PortfolioOrderRow(TypedDict):
    l03: str | None
    l01: float | None


class PortfolioValue(TypedDict):
    rows: int
    counts: dict[str, int]
    mean_ens: float


class HighRiskAlert(TypedDict):
    id: str
    order_id: str
    merchant: str
    decision: str
    score: float


def f18_device_embed_vec(uas: list[str], clicks: list[int], days: list[int]) -> list[DeviceEmbedVec]:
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

def f24_pay_history_profile(hists: list[list[int]], pm: list[str]) -> list[PayHistoryProfile]:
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

def m24_device_pack(em: list[DeviceEmbedVec], m23: list[float]) -> list[DevicePack]:
    # ~3.2 KiB packed device payload
    return [{"score": s, "ua": e["ua"], "emb": e["emb"]} for e, s in zip(em, m23)]

# Payment/Account branch (m25..m32)
def m25_bin_avs(bn: list[float], ac: list[float]) -> list[float]:
    return [round(b * 0.6 + a * 0.9, 3) for b, a in zip(bn, ac)]

def m26_acct_email(ad: list[float], em: list[float]) -> list[float]:
    return [round(a * 0.8 + e * 0.7, 3) for a, e in zip(ad, em)]

def m27_promo_acct(pr: list[float], ad: list[float]) -> list[float]:
    return [round(p * 0.5 + a * 0.6, 3) for p, a in zip(pr, ad)]

def m28_hist_avg_sig(hp: list[PayHistoryProfile]) -> list[float]:
    return [round(min(h["avg"] / 100.0, 40.0), 3) for h in hp]

def m29_hist_spike(hp: list[PayHistoryProfile]) -> list[float]:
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
    dp: list[DevicePack], x17: list[float], x19: list[float], x23: list[float]
) -> list[FullFeaturePack]:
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

def r16_policy_pack_check(pk: list[FullFeaturePack]) -> list[float]:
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
    ens: list[float], pol: list[float], dec: list[str], pk: list[FullFeaturePack]
) -> list[AuditReasonV1]:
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
    ens: list[float], pol: list[float], dec: list[str], pk: list[FullFeaturePack]
) -> list[AuditReasonV2]:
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

def l05_portfolio_value(rows: Iterator[PortfolioOrderRow]) -> PortfolioValue:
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

def l06_high_risk_alerts(oid: str, merchant: str, dec: str, ens: float) -> Iterator[HighRiskAlert]:
    if dec in ("block", "review"):
        yield {"id": f"al_{oid}", "order_id": oid, "merchant": merchant, "decision": dec, "score": ens}


def rss_mib() -> dict:
    return {
        "self_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1),
        "children_mib": round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0, 1),
    }


def job_summary(p: fg.Project, job_id: str) -> dict:
    row = p.sql(
        _LANE, """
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
        _LANE, """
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
        _LANE, "SELECT op, COUNT(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op",
        [job_id],
    ).to_pylist()
    return {**row, "slowest_ops": slowest, "errors": errs}


def main() -> None:
    report: dict = {"pipeline": "p3_feature_dag_100ops", "rows": 600, "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p3_") as tmpdir:
        t0 = time.perf_counter()
        p = fg.project("p3_feature_dag", store=tmpdir)
        p.replace(_LANE, "p3_feature_dag.p3_feature_dag_100ops.orders", make_orders(600, start=0))
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        report["phases"].append(
            {
                "phase": "define_and_plan",
                "wall_s": round(time.perf_counter() - t0, 4),
                "plan": bool(pln),
            }
        )

        t0 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="cold_102ops").wait(60)
        report["phases"].append(
            {
                "phase": "cold_run",
                "status": j_cold.status,
                "wall_s": round(time.perf_counter() - t0, 4),
                **job_summary(p, j_cold.id),
            }
        )

        t0 = time.perf_counter()
        j_warm = p.run_lane(TRUN_PATH, target="cold_102ops").wait(60)
        report["phases"].append(
            {
                "phase": "warm_rerun",
                "status": j_warm.status,
                "wall_s": round(time.perf_counter() - t0, 4),
                **job_summary(p, j_warm.id),
            }
        )

        t0 = time.perf_counter()
        p.append(_LANE, "p3_feature_dag.p3_feature_dag_100ops.orders", make_orders(20, start=600))
        j_inc = p.run_lane(TRUN_PATH, target="cold_102ops").wait(60)
        report["phases"].append(
            {
                "phase": "append_20_and_rerun",
                "status": j_inc.status,
                "wall_s": round(time.perf_counter() - t0, 4),
                **job_summary(p, j_inc.id),
            }
        )

        report["peak_rss"] = rss_mib()

    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
