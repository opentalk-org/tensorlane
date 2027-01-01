from ops._types import DevicePack, FullFeaturePack


def x01_mon_dev(m8: list[float], m23: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m8, m23, strict=True)]


def x02_mon_pay(m8: list[float], m31: list[float]) -> list[float]:
    return [round(0.4 * a + 0.6 * b, 3) for a, b in zip(m8, m31, strict=True)]


def x03_dev_pay(m23: list[float], m31: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m23, m31, strict=True)]


def x04_usd_hist(m2: list[float], m28: list[float]) -> list[float]:
    return [round(a * 10.0 + b * 0.5, 3) for a, b in zip(m2, m28, strict=True)]


def x05_mon_geo(m8: list[float], m15: list[float]) -> list[float]:
    return [round(0.45 * a + 0.55 * b, 3) for a, b in zip(m8, m15, strict=True)]


def x06_geo_dev(m15: list[float], m23: list[float]) -> list[float]:
    return [round(0.55 * a + 0.45 * b, 3) for a, b in zip(m15, m23, strict=True)]


def x07_geo_pay(m15: list[float], m31: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 3) for a, b in zip(m15, m31, strict=True)]


def x08_geo_flag_pay(m16: list[int], m32: list[int]) -> list[int]:
    return [a + b for a, b in zip(m16, m32, strict=True)]


def x09_fx_geo(m4: list[float], m9: list[float]) -> list[float]:
    return [round(a * 5.0 + b * 0.5, 3) for a, b in zip(m4, m9, strict=True)]


def x10_log_ent(m5: list[float], m18: list[float]) -> list[float]:
    return [round(a * 0.4 + b * 0.6, 3) for a, b in zip(m5, m18, strict=True)]


def x11_vel_promo(m19: list[float], m27: list[float]) -> list[float]:
    return [round(a * 0.5 + b * 0.5, 3) for a, b in zip(m19, m27, strict=True)]


def x12_bin_ua(m25: list[float], m17: list[float]) -> list[float]:
    return [round(a * 0.6 + b * 0.4, 3) for a, b in zip(m25, m17, strict=True)]


def x13_tier_acct(m7: list[float], m26: list[float]) -> list[float]:
    return [round(a * 0.4 + b * 0.6, 3) for a, b in zip(m7, m26, strict=True)]


def x14_emb_hist(m21: list[float], m29: list[float]) -> list[float]:
    return [round(a * 0.5 + b * 0.5, 3) for a, b in zip(m21, m29, strict=True)]


def x15_geo_vel(m11: list[float], m22: list[float]) -> list[float]:
    return [round(a * 0.55 + b * 0.45, 3) for a, b in zip(m11, m22, strict=True)]


def x16_crypto_geo(m30: list[float], m13: list[float]) -> list[float]:
    return [round(a * 0.7 + b * 0.3, 3) for a, b in zip(m30, m13, strict=True)]


def x17_quad_a(x1: list[float], x2: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x1, x2, strict=True)]


def x18_quad_b(x3: list[float], x4: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x3, x4, strict=True)]


def x19_quad_c(x5: list[float], x6: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x5, x6, strict=True)]


def x20_quad_d(x7: list[float], x9: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x7, x9, strict=True)]


def x21_quad_e(x10: list[float], x11: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x10, x11, strict=True)]


def x22_quad_f(x12: list[float], x13: list[float]) -> list[float]:
    return [round(0.5 * (a + b), 3) for a, b in zip(x12, x13, strict=True)]


def x23_quad_g(x14: list[float], x15: list[float], x16: list[float]) -> list[float]:
    return [round((a + b + c) / 3.0, 3) for a, b, c in zip(x14, x15, x16, strict=True)]


def x24_full_feature_pack(
    dp: list[DevicePack], x17: list[float], x19: list[float], x23: list[float]
) -> list[FullFeaturePack]:
    return [
        FullFeaturePack(ua=d.ua, s_a=a, s_c=c, s_g=g, emb=d.emb)
        for d, a, c, g in zip(dp, x17, x19, x23, strict=True)
    ]
