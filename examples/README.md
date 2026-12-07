# Fieldgraph Examples

- **`basics/`** — 4 minimal quickstart pipelines (`cache`, `failures`, `shapes`, `train`).
- **`demo_rl/`** — Full multi-stage speech data-prep + SFT + online GRPO RL feedback loop (`dev.trun`).
- **`pipelines/`** — 36 end-to-end pipelines grouped by domain:
  - `finance/` — clearing, order-book proto, fraud triage, quant signals, Monte Carlo, customs (6)
  - `ml/` — RAG ingestion, 100-op feature DAG, active learning loop, adtech, multimodal & checkpoint blobs (7)
  - `bio/` — clinical PK screening, 100-op genomics, PGx, WES, genomics (5)
  - `geospatial_robotics/` — satellite EO, earth obs, aviation streaming, maritime dispatch, robotics fleet (6)
  - `data_ops/` — IoT telemetry, resilient crawler ETL, multi-source logs, ticket triage, KG CRUD, supply chain (6)
  - `runtime/` — live follow, actors & concurrency, async chaos, multiprocess ops, reducers/keep/refresh (6)

Run any example:
```sh
fg check examples/basics/cache.trun
uv run --project python python examples/basics/cache.py
```
