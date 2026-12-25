import asyncio
import hashlib
import math
import random
from collections.abc import Iterator

from ops._types import (
    DeviceEmbedVec,
    FeatureOrder,
    GeoHash,
    PayHistoryProfile,
    PaymentHistory,
)


def make_orders(
    n: int, start: int = 0, seed: int = 2026
) -> Iterator[tuple[FeatureOrder, PaymentHistory]]:
    rng = random.Random(seed + start)
    merchants = [f"m_{i:02d}" for i in range(25)]
    countries = ["US", "GB", "DE", "CA", "JP", "FR", "BR", "NG", "VN"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    uas = ["Chrome/128", "Safari/17", "Firefox/129", "MobileApp/4.2", "Headless/1.0"]
    domains = ["gmail.com", "outlook.com", "corp.io", "tempmail.xyz", "proton.me"]
    for i in range(start, start + n):
        cur = rng.choice(currencies)
        amt = rng.randint(500, 220_000)
        if cur == "JPY":
            amt *= 100
        # Include a realistic ~400B raw history list per row
        hist = [rng.randint(10, 5000) for _ in range(24)]

        yield (
            FeatureOrder(
                id=f"ord_{i:05d}",
                order_ts=1_730_000_000 + i * 29,
                customer_id=f"c_{rng.randint(1, 300):04d}",
                merchant=rng.choice(merchants),
                country=rng.choice(countries),
                currency=cur,
                amount_cents=amt,
                items_count=rng.randint(1, 9),
                payment_method=rng.choice(methods),
                ip_addr=f"{rng.randint(10, 223)}.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}",
                ua=rng.choice(uas),
                screen_w=rng.choice([390, 768, 1280, 1440, 1920, 2560]),
                cookie_days=rng.randint(0, 720),
                session_clicks=rng.randint(1, 140),
                acct_days=rng.randint(0, 1500),
                email_domain=rng.choice(domains),
                promo_uses=rng.randint(0, 6),
                avs_ok=rng.random() > 0.15,
                cvv_ok=rng.random() > 0.10,
                bin_num=rng.randint(400000, 559999),
                tz_delta_h=rng.randint(-6, 6),
            ),
            PaymentHistory(hist),
        )


def f01_usd_amount(amt: list[int], cur: list[str]) -> list[float]:
    fx = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067}
    return [round(a / 100.0 * fx[c], 2) for a, c in zip(amt, cur, strict=True)]


def f02_log_amount(amt: list[int]) -> list[float]:
    return [round(math.log1p(max(a, 0) / 100.0), 4) for a in amt]


def f03_unit_price(amt: list[int], cnt: list[int]) -> list[float]:
    return [round(a / 100.0 / max(c, 1), 2) for a, c in zip(amt, cnt, strict=True)]


def f04_round_amount_flag(amt: list[int]) -> list[int]:
    return [1 if a % 10000 == 0 else 0 for a in amt]


def f05_fx_spread_bps(cur: list[str]) -> list[float]:
    spread = {"USD": 0.0, "EUR": 12.0, "GBP": 15.0, "CAD": 20.0, "JPY": 28.0}
    return [spread.get(c, 35.0) for c in cur]


def f06_ticket_tier(amt: list[int]) -> list[int]:
    return [3 if a > 120000 else 2 if a > 40000 else 1 for a in amt]


def f07_ip_octet_class(ips: list[str]) -> list[int]:
    return [int(ip.split(".")[0]) // 32 for ip in ips]


def f08_country_risk_wt(ctrys: list[str]) -> list[float]:
    return [28.0 if c in ("NG", "RU", "BR", "ID", "VN") else 4.0 for c in ctrys]


def f09_tz_offset_delta(tz: list[int]) -> list[float]:
    return [float(abs(t)) * 3.5 for t in tz]


async def f10_asn_reputation(oid: str, ip: str, faults: bool) -> float:
    await asyncio.sleep(0.002)
    if faults and oid in ("ord_00077", "ord_00333"):
        raise ValueError(f"ASN_CORRUPT_PACKET for {oid}")
    h = hashlib.blake2b(ip.encode(), digest_size=2).digest()
    return round(int.from_bytes(h, "little") % 1000 / 10.0, 2)


async def f11_proxy_signal(ip: str, ctry: str) -> float:
    await asyncio.sleep(0.003)
    h = hashlib.blake2b(f"{ip}:{ctry}".encode(), digest_size=2).digest()
    return 1.0 if h[0] % 7 == 0 else 0.0


def f12_geo_hash_vec(ips: list[str], ctrys: list[str]) -> list[GeoHash]:
    out = []
    for ip, c in zip(ips, ctrys, strict=True):
        d = hashlib.blake2b(f"{ip}|{c}".encode(), digest_size=32).digest()
        out.append([round(((d[j % 32] ^ j * 7) & 255) / 255.0, 4) for j in range(128)])
    return [GeoHash(row) for row in out]


def f13_ua_family(uas: list[str]) -> list[float]:
    w = {
        "Headless/1.0": 45.0,
        "MobileApp/4.2": 4.0,
        "Chrome/128": 8.0,
        "Safari/17": 6.0,
        "Firefox/129": 10.0,
    }
    return [w.get(u, 15.0) for u in uas]


def f14_screen_bucket(ws: list[int]) -> list[int]:
    return [0 if w < 500 else 1 if w < 1400 else 2 for w in ws]


def f15_device_entropy(uas: list[str], ws: list[int]) -> list[float]:
    out = []
    for u, w in zip(uas, ws, strict=True):
        s = f"{u}:{w}"
        out.append(round(len(set(s)) / max(len(s), 1) * 20.0, 3))
    return out


def f16_cookie_age_score(days: list[int]) -> list[float]:
    return [round(25.0 / (1.0 + d / 14.0), 3) for d in days]


def f17_session_velocity(clicks: list[int]) -> list[float]:
    return [round(min(c * 0.4, 40.0), 2) for c in clicks]


def f18_device_embed_vec(
    uas: list[str], clicks: list[int], days: list[int]
) -> list[DeviceEmbedVec]:
    out = []
    for u, c, d in zip(uas, clicks, days, strict=True):
        seed_b = hashlib.blake2b(f"{u}:{c}:{d}".encode(), digest_size=32).digest()
        emb = [round((seed_b[k % 32] + k) % 200 / 200.0, 4) for k in range(160)]
        out.append(DeviceEmbedVec(ua=u, emb=emb, norm=round(sum(emb), 3)))
    return out


def f19_bin_issuer_risk(bins: list[int]) -> list[float]:
    return [round(b % 97 / 2.5, 2) for b in bins]


def f20_avs_cvv_matrix(avs: list[bool], cvv: list[bool]) -> list[float]:
    return [(0.0 if a else 18.0) + (0.0 if c else 24.0) for a, c in zip(avs, cvv, strict=True)]


def f21_acct_age_decay(days: list[int]) -> list[float]:
    return [round(30.0 * math.exp(-d / 90.0), 3) for d in days]


def f22_email_domain_risk(doms: list[str]) -> list[float]:
    r = {
        "tempmail.xyz": 38.0,
        "proton.me": 14.0,
        "gmail.com": 5.0,
        "outlook.com": 6.0,
        "corp.io": 2.0,
    }
    return [r.get(d, 10.0) for d in doms]


def f23_promo_abuse_sig(uses: list[int]) -> list[float]:
    return [float(u * u) * 1.5 for u in uses]


def f24_pay_history_profile(hists: list[list[int]], pm: list[str]) -> list[PayHistoryProfile]:
    out = []
    for h, m in zip(hists, pm, strict=True):
        avg = sum(h) / max(len(h), 1)
        mx = max(h) if h else 0
        deltas = [round((v - avg) / max(avg, 1.0), 4) for v in h]
        pad_profile = [round(math.sin(k * 0.2 + avg * 0.001), 4) for k in range(120)]
        out.append(
            PayHistoryProfile(method=m, avg=round(avg, 2), max=mx, deltas=deltas, curve=pad_profile)
        )
    return out
