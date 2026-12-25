from ops._types import DeviceEmbedVec, DevicePack, PayHistoryProfile


def m01_usd_z(u: list[float], logs: list[float]) -> list[float]:
    return [round((a - 500.0) / 300.0 + b * 0.2, 4) for a, b in zip(u, logs, strict=True)]


def m02_unit_ratio(u: list[float], up: list[float]) -> list[float]:
    return [round(up_i / max(u_i, 1.0), 4) for u_i, up_i in zip(u, up, strict=True)]


def m03_round_tier(rf: list[int], tt: list[int]) -> list[float]:
    return [float(r * 12 + t * 5) for r, t in zip(rf, tt, strict=True)]


def m04_fx_usd_cost(u: list[float], sp: list[float]) -> list[float]:
    return [round(u_i * sp_i / 10000.0, 4) for u_i, sp_i in zip(u, sp, strict=True)]


def m05_log_sq(logs: list[float]) -> list[float]:
    return [round(x * x, 4) for x in logs]


def m06_amt_cap(u: list[float]) -> list[float]:
    return [min(x / 20.0, 50.0) for x in u]


def m07_tier_spread(tt: list[int], sp: list[float]) -> list[float]:
    return [round(t * 4.0 + s * 0.3, 3) for t, s in zip(tt, sp, strict=True)]


def m08_mon_composite(m1: list[float], m3: list[float], m6: list[float]) -> list[float]:
    return [
        round(max(0.0, a * 4.0 + b * 0.6 + c * 0.5), 3) for a, b, c in zip(m1, m3, m6, strict=True)
    ]


def m09_ip_ctry(oc: list[int], cw: list[float]) -> list[float]:
    return [round(o * 2.5 + c, 3) for o, c in zip(oc, cw, strict=True)]


def m10_asn_clean(asn: list[float], cw: list[float]) -> list[float]:
    return [round(a * 0.5 + c * 0.5, 3) for a, c in zip(asn, cw, strict=True)]


def m11_proxy_tz(pr: list[float], tz: list[float]) -> list[float]:
    return [round(p * 30.0 + t, 3) for p, t in zip(pr, tz, strict=True)]


def m12_geo_vec_l1(gv: list[list[float]]) -> list[float]:
    return [round(sum(v) / max(len(v), 1) * 40.0, 3) for v in gv]


def m13_geo_vec_max(gv: list[list[float]]) -> list[float]:
    return [round(max(v) * 20.0, 3) for v in gv]


def m14_asn_proxy(asn: list[float], pr: list[float]) -> list[float]:
    return [round(a * (1.0 + p * 0.5), 3) for a, p in zip(asn, pr, strict=True)]


def m15_geo_composite_v1(
    m9: list[float], m10: list[float], m11: list[float], m12: list[float]
) -> list[float]:
    return [
        round(0.3 * a + 0.3 * b + 0.25 * c + 0.15 * d, 3)
        for a, b, c, d in zip(m9, m10, m11, m12, strict=True)
    ]


def m15_geo_composite_v2(
    m9: list[float], m10: list[float], m11: list[float], m12: list[float]
) -> list[float]:
    return [
        round(0.2 * a + 0.4 * b + 0.35 * c + 0.05 * d + 5.0, 3)
        for a, b, c, d in zip(m9, m10, m11, m12, strict=True)
    ]


def m16_geo_alert_flag(m14: list[float], m15: list[float]) -> list[int]:
    return [1 if a > 60.0 or b > 35.0 else 0 for a, b in zip(m14, m15, strict=True)]


def m17_ua_screen(ua: list[float], sb: list[int]) -> list[float]:
    return [round(u + (8.0 if s == 0 else 0.0), 3) for u, s in zip(ua, sb, strict=True)]


def m18_ent_cookie(en: list[float], ck: list[float]) -> list[float]:
    return [round(e * 0.7 + c * 1.1, 3) for e, c in zip(en, ck, strict=True)]


def m19_vel_cookie(vl: list[float], ck: list[float]) -> list[float]:
    return [round(v * 0.6 + c * 0.8, 3) for v, c in zip(vl, ck, strict=True)]


def m20_emb_energy(em: list[DeviceEmbedVec]) -> list[float]:
    return [round(e.norm / 5.0, 3) for e in em]


def m21_emb_head(em: list[DeviceEmbedVec]) -> list[float]:
    return [round(sum(e.emb[:16]), 3) for e in em]


def m22_ua_vel(ua: list[float], vl: list[float]) -> list[float]:
    return [round(0.5 * u + 0.5 * v, 3) for u, v in zip(ua, vl, strict=True)]


def m23_dev_composite(m17: list[float], m18: list[float], m20: list[float]) -> list[float]:
    return [round(0.4 * a + 0.4 * b + 0.2 * c, 3) for a, b, c in zip(m17, m18, m20, strict=True)]


def m24_device_pack(em: list[DeviceEmbedVec], m23: list[float]) -> list[DevicePack]:
    return [DevicePack(score=s, ua=e.ua, emb=e.emb) for e, s in zip(em, m23, strict=True)]


def m25_bin_avs(bn: list[float], ac: list[float]) -> list[float]:
    return [round(b * 0.6 + a * 0.9, 3) for b, a in zip(bn, ac, strict=True)]


def m26_acct_email(ad: list[float], em: list[float]) -> list[float]:
    return [round(a * 0.8 + e * 0.7, 3) for a, e in zip(ad, em, strict=True)]


def m27_promo_acct(pr: list[float], ad: list[float]) -> list[float]:
    return [round(p * 0.5 + a * 0.6, 3) for p, a in zip(pr, ad, strict=True)]


def m28_hist_avg_sig(hp: list[PayHistoryProfile]) -> list[float]:
    return [round(min(h.avg / 100.0, 40.0), 3) for h in hp]


def m29_hist_spike(hp: list[PayHistoryProfile]) -> list[float]:
    return [round(h.max / max(h.avg, 1.0) * 5.0, 3) for h in hp]


def m30_crypto_avs(hp: list[PayHistoryProfile], ac: list[float]) -> list[float]:
    return [
        round((18.0 if h.method == "crypto" else 0.0) + a, 3) for h, a in zip(hp, ac, strict=True)
    ]


def m31_pay_composite(m25: list[float], m26: list[float], m29: list[float]) -> list[float]:
    return [round(0.45 * a + 0.35 * b + 0.2 * c, 3) for a, b, c in zip(m25, m26, m29, strict=True)]


def m32_pay_flag(m30: list[float], m31: list[float]) -> list[int]:
    return [1 if a > 30.0 or b > 32.0 else 0 for a, b in zip(m30, m31, strict=True)]
