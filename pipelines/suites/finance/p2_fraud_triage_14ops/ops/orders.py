"""Deterministic synthetic input streams."""

import random
from collections.abc import Iterator

from ops._types import FraudOrder, Merchant


def make_merchants(n: int, seed: int) -> Iterator[Merchant]:
    rng = random.Random(seed)
    cats = [
        "electronics",
        "digital_goods",
        "apparel",
        "travel",
        "gaming",
        "grocery",
        "luxury",
    ]
    for i in range(n):
        yield Merchant(
            id=f"m_{i:02d}",
            category=cats[i % len(cats)],
            chargeback_rate_bps=rng.randint(15, 220),
            tenure_days=rng.randint(10, 1800),
        )


def make_orders(n: int, merchants: list[str], seed: int) -> Iterator[FraudOrder]:
    rng = random.Random(seed)
    countries = ["US", "GB", "DE", "CA", "JP", "AU", "FR", "BR", "NG", "VN"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY", "AUD"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    skus = [
        "SKU-PHONE",
        "SKU-GIFT",
        "SKU-SHOE",
        "SKU-GPU",
        "SKU-TKT",
        "SKU-BOOK",
        "SKU-WATCH",
    ]
    for i in range(n):
        cur = rng.choice(currencies)
        amt = rng.randint(800, 250_000)
        if cur == "JPY":
            amt *= 100
        n_items = rng.randint(1, 3)
        chosen_skus = ",".join(rng.choice(skus) for _ in range(n_items))
        avs = rng.choice(["Y", "Y", "Y", "N", "U"])
        cvv = rng.choice(["M", "M", "M", "N"])
        pay_meta = f"bin={rng.randint(400000, 559999)};avs={avs};cvv={cvv};3ds={rng.randint(0, 1)}"
        dev_fp = (
            f"ua=Chrome/{rng.randint(110, 131)};"
            f"tz={rng.choice(['UTC', 'EST', 'PST', 'CET', 'JST'])};"
            f"scr={rng.choice(['1920x1080', '1440x900', '390x844'])};"
            f"d={rng.randint(1, 900)}"
        )
        yield FraudOrder(
            id=f"ord_{i:05d}",
            order_ts=1_730_000_000 + i * 19,
            customer_id=f"cust_{rng.randint(1, 750):04d}",
            merchant=rng.choice(merchants),
            country=rng.choice(countries),
            currency=cur,
            amount_cents=amt,
            items_count=n_items,
            skus_csv=chosen_skus,
            payment_method=rng.choice(methods),
            pay_meta=pay_meta,
            device_fp=dev_fp,
            ip_addr=f"{rng.randint(11, 223)}.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}",
            is_new_account=rng.random() < 0.22,
        )
