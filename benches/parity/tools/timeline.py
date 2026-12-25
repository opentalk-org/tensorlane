"""Diagnostic: run one point's Tensorlane side once per salt under a profile and print every
storage request with its timing relative to the start of `tl run`.

    python3 benches/parity/tools/timeline.py POINT [PROFILE] [RUNS]"""

import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import net  # noqa: E402

net.enter([str(Path(__file__).resolve()), *sys.argv[1:]])

import harness  # noqa: E402
import points  # noqa: E402

point = points.REGISTRY[sys.argv[1]]
profile = sys.argv[2] if len(sys.argv) > 2 else point.profile
runs = int(sys.argv[3]) if len(sys.argv) > 3 else 2
work = HERE.parents[1] / "target/parity/timeline" / time.strftime("%H%M%S")
work.mkdir(parents=True)
lab = harness.Lab(work, work / "trials.jsonl")
try:
    harness.setup(lab, point)
    lab.shape(profile)
    for salt in range(1, runs + 1):
        lab.project.write(point.files(salt))
        lab.stub.cut()
        start_us = time.time() * 1e6
        result, wall = lab.project.run(point.target)
        print(f"run salt={salt} wall={wall:.3f}s leases={result['leases']}")
        for r in sorted(lab.stub.cut(), key=lambda r: r["start_us"]):
            print(f"  {(r['start_us'] - start_us) / 1e3:8.1f} +{(r['end_us'] - r['start_us']) / 1e3:7.1f} ms "
                  f"{r['op']:18} {r['status']} in={r['bytes_in']:>9} out={r['bytes_out']:>9} conn={r['conn']} {r['key'][-56:]}")
finally:
    lab.close()
