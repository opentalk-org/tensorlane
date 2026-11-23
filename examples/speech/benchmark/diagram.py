"""Export the native Fieldgraph diagram of a completed benchmark job."""

import argparse
import json
import subprocess
from pathlib import Path

from .types import BenchmarkResult


def write_diagram(result: BenchmarkResult | str | Path, output: str | Path = "diagram.md") -> Path:
    if isinstance(result, (str, Path)):
        result = json.loads(Path(result).read_text())
    run = result["run"]
    command = [
        "fg",
        "diagram",
        run["job_id"],
        "--project",
        "tts-benchmark",
        "--cluster" if run.get("cluster") else "--store",
        run.get("cluster") or run["store"],
        "--rows",
        "0",
    ]
    diagram = subprocess.run(command, check=True, capture_output=True, text=True)
    output = Path(output).resolve()
    output.write_text(diagram.stdout)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("--output", type=Path, default=Path("diagram.md"))
    args = parser.parse_args()
    print(write_diagram(args.result, args.output))
