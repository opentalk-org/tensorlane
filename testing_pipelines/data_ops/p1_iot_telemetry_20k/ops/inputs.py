from __future__ import annotations

import math
from collections.abc import Iterator

from ops._types import Device, SensorReading


def make_devices(n_devices: int = 40) -> list[Device]:
    zones = ["north-fab", "south-fab", "boiler-east", "cleanroom-west"]
    models = ["SensPro-X1", "SensPro-X2", "VibGuard-4", "ThermoEdge-9"]
    return [
        Device(
            id=f"dev-{d:02d}",
            device_id=f"dev-{d:02d}",
            zone=zones[d % len(zones)],
            model=models[d % len(models)],
            temp_offset=round((d % 7 - 3) * 0.25, 3),
            vib_scale=round(0.9 + d % 5 * 0.05, 3),
        )
        for d in range(n_devices)
    ]


def make_readings(start_idx: int, count: int, n_devices: int = 40) -> Iterator[SensorReading]:
    for i in range(start_idx, start_idx + count):
        d = i % n_devices
        step = i // n_devices
        base_temp = 42.0 + d % 10 * 1.3 + 4.5 * math.sin(step * 0.17 + d)
        base_vib = 0.8 + 0.35 * math.cos(step * 0.29 + d * 0.5)
        if step % 97 == d % 13:
            base_temp += 18.0
            base_vib += 2.4
        voltage = 3.3 + 0.05 * math.sin(step * 0.05) - (0.35 if step % 211 == d else 0.0)
        if i % 200 == 17:
            packet_hex = f"TRANSIENT:{i:06x}"
        elif i % 200 == 113:
            packet_hex = f"CORRUPT:{i:06x}"
        else:
            packet_hex = f"OK:{i & 65535:04x}:{int(base_temp * 10) & 4095:03x}"
        yield SensorReading(
            id=f"r-{i:06d}",
            device_id=f"dev-{d:02d}",
            ts=1700000000 + i * 5,
            raw_temp=round(base_temp, 4),
            raw_vib=round(base_vib, 4),
            voltage=round(voltage, 4),
            packet_hex=packet_hex,
            firmware=f"v2.{d % 4}.{step % 3}",
            rssi=-55 - i % 35,
            battery_pct=round(max(5.0, 100.0 - step % 90), 2),
            overheat=base_temp > 58.0,
            low_batt=100.0 - step % 90 < 20.0,
        )
