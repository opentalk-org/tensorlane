from collections.abc import Iterator

from ops._types import (
    AuditReasonV1,
    AuditReasonV2,
    DecisionCount,
    FullFeaturePack,
    HighRiskAlert,
    PortfolioOrderRow,
    PortfolioValue,
)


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
    return [round(f * 25.0 + v * 0.5, 2) for f, v in zip(x8, x19, strict=True)]


def r08_crypto_burst(x23: list[float]) -> list[float]:
    return [round(min(v * 1.1, 100.0), 2) for v in x23]


def r09_policy_mon(x1: list[float], x2: list[float]) -> list[float]:
    return [round(max(a, b), 2) for a, b in zip(x1, x2, strict=True)]


def r10_policy_dev(x3: list[float], x10: list[float]) -> list[float]:
    return [round(max(a, b), 2) for a, b in zip(x3, x10, strict=True)]


def r11_policy_promo(x11: list[float], x14: list[float]) -> list[float]:
    return [round(0.6 * a + 0.4 * b, 2) for a, b in zip(x11, x14, strict=True)]


def r12_policy_issuer(x12: list[float], x13: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x12, x13, strict=True)]


def r13_policy_net(x15: list[float], x16: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x15, x16, strict=True)]


def r14_policy_hist(x4: list[float], x9: list[float]) -> list[float]:
    return [round(0.5 * a + 0.5 * b, 2) for a, b in zip(x4, x9, strict=True)]


def r15_policy_geo_strict(x5: list[float], x7: list[float]) -> list[float]:
    return [round(0.55 * a + 0.45 * b, 2) for a, b in zip(x5, x7, strict=True)]


def r16_policy_pack_check(pk: list[FullFeaturePack]) -> list[float]:
    return [round((p.s_a + p.s_c + p.s_g) / 3.0, 2) for p in pk]


def l01_ensemble_score(
    r1: list[float],
    r2: list[float],
    r3: list[float],
    r4: list[float],
    r5: list[float],
    r6: list[float],
    r7: list[float],
    r8: list[float],
) -> list[float]:
    return [
        round(min((a + b + c + d + e + f + g + h) / 8.0, 100.0), 2)
        for a, b, c, d, e, f, g, h in zip(r1, r2, r3, r4, r5, r6, r7, r8, strict=True)
    ]


def l02_policy_score(
    r9: list[float],
    r10: list[float],
    r11: list[float],
    r12: list[float],
    r13: list[float],
    r14: list[float],
    r15: list[float],
    r16: list[float],
) -> list[float]:
    return [
        round(min((a + b + c + d + e + f + g + h) / 8.0, 100.0), 2)
        for a, b, c, d, e, f, g, h in zip(r9, r10, r11, r12, r13, r14, r15, r16, strict=True)
    ]


def l03_final_decision(ens: list[float], pol: list[float]) -> list[str]:
    out = []
    for e, p in zip(ens, pol, strict=True):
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
    return [
        AuditReasonV1(version="v1", decision=d, ens=e, pol=p, ua=k.ua, top_emb=k.emb[:96])
        for e, p, d, k in zip(ens, pol, dec, pk, strict=True)
    ]


def l04_audit_reason_v2(
    ens: list[float], pol: list[float], dec: list[str], pk: list[FullFeaturePack]
) -> list[AuditReasonV2]:
    return [
        AuditReasonV2(
            version="v2",
            decision=d,
            ens=e,
            pol=p,
            margin=round(0.55 * e + 0.45 * p - 28.0, 2),
            ua=k.ua,
            top_emb=k.emb[:96],
        )
        for e, p, d, k in zip(ens, pol, dec, pk, strict=True)
    ]


def l05_portfolio_value(rows: Iterator[PortfolioOrderRow]) -> PortfolioValue:
    counts = {"approve": 0, "review": 0, "block": 0}
    total = 0.0
    n = 0
    for row in rows:
        counts[row.l03] += 1
        total += row.l01
        n += 1
    return PortfolioValue(
        n, [DecisionCount(k, v) for k, v in counts.items()], round(total / max(1, n), 3)
    )


def l06_high_risk_alerts(oid: str, merchant: str, dec: str, ens: float) -> Iterator[HighRiskAlert]:
    if dec in ("block", "review"):
        yield HighRiskAlert(
            id=f"al_{oid}", order_id=oid, merchant=merchant, decision=dec, score=ens
        )
