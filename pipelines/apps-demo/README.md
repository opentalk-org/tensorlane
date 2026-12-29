# Apps & Static Views Demo

Self-contained offline example showing:
- **Static View (`views/eval.html`)** powered by `/tl.js` (SQL reads, Range `<audio>` playback, live SSE `subscribe`).
- **Interactive App (`apps/rater/app.py`)** using `sdks/python/tensorlane` persistent client (`tl.connect`) for blind MOS rating and binary WAV recording upload with RMS quality checks.

## Run in an isolated scratch copy

When running from a Tensorlane checkout without installing the Python wheel,
export `PYTHONPATH="$PWD/sdks/python"` (and `TL_WORKER_PYTHON` if your Python worker
environment is not the default `python3`) before changing into the scratch directory:

```sh
export PYTHONPATH="$PWD/sdks/python"
export TL_WORKER_PYTHON="$(which python3)"

demo=$(mktemp -d)
cp -r pipelines/apps-demo/. "$demo/"
cd "$demo"
git init && git add -A && git commit -m init
tl check --update-lock --codegen

# Seed sample clips and run pipeline
python3 -c '
import tensorlane as tl
tl.connect().table("pipeline.tlane:clips").append([
  {"id": "c1", "prompt": "Low tone", "model": "model_a", "freq_hz": 440.0},
  {"id": "c2", "prompt": "High tone", "model": "model_b", "freq_hz": 880.0},
])
'
tl run pipeline.tlane:leaderboard

# 1. Inspect schema JSON (paste into any LLM prompt to build new views/apps)
tl schema --json

# 2. Open the static view inside Workbench
tl ui --view views/eval.html --port 0

# 3. Run the interactive app (managed mode — starts scoped API + app together)
tl app list
tl app run rater --port 8080

# 4. Run with live open-protocol gateways (PostgreSQL wire + Prometheus /metrics)
TL_SQL_WIRE_LISTEN=127.0.0.1:5433 TL_METRICS_LISTEN=127.0.0.1:9090 tl app run rater --port 8080

# 5. Watch live vote deltas from another terminal
tl watch pipeline.tlane:votes --format ndjson

# 6. Keep leaderboard updated automatically as votes arrive
tl run pipeline.tlane:leaderboard --continuous --debounce 500ms
```
