# Tensorlane reference pipelines

The suite lists 50 target workloads. The repository currently ships one project under [`pipelines/`](../pipelines/). The rest of the list describes coverage goals. [Acceptance scenarios](#test-scenarios) apply as execution capabilities land.

## Available workload

The [TTS benchmark](../pipelines/tts-benchmark/README.md) compares English and Polish speech across shared prompts. Its [six presets](../tl.toml) select `coverage`, `audio`, `accuracy`, `quality`, `comparison` and `listening`. Run these commands from the Tensorlane repository root.

```sh
cargo build --locked -p tl
target/debug/tl --locked check
target/debug/tl --json --locked plan comparison
cargo test --locked -p tl --test tts_benchmark
```

The [lineage tests](../pipelines/tts-benchmark/tests/lineage.rs) exercise compilation and dependency changes. A [preview](cli.md#local-preview) resolves Git-visible fixtures and reports proposed work. It does not load models, synthesize audio or measure inference speed. The benchmark guide lists the separate Python and checkpoint prerequisites.

## 1. Speech and audio

1. [TTS benchmark](../pipelines/tts-benchmark/README.md)
2. TTS training
3. ASR training
4. Speaker diarization
5. Turn detection / turn head training
6. Real-time voice assistant
7. Audio enhancement and source separation
8. Multilingual speech translation

## 2. Data acquisition and processing

9. UltraData — Hugging Face, YouTube, OpenASR, websites
10. Dynamic recursive web crawler
11. Common Crawl processing
12. Global dataset deduplication
13. Dataset version comparison
14. Human annotation platform
15. Database change-data capture
16. Multimodal dataset construction

## 3. Model training and evaluation

17. LLM supervised fine-tuning
18. DPO training
19. GRPO training
20. Knowledge distillation
21. Active learning
22. Synthetic dataset generation
23. Hyperparameter optimization
24. Model merging and evaluation
25. Online learning
26. Multimodal model training

## 4. Inference and agents

27. Distributed LLM serving
28. Multi-agent coding benchmark
29. RAG with incremental indexing
30. Knowledge graph construction
31. Search engine
32. Large-scale embedding clustering

## 5. Stateful and distributed systems

33. Distributed RL environments
34. Multiplayer game simulation
35. Trading backtester
36. Video surveillance analytics
37. IoT anomaly detection
38. External API enrichment

## 6. Computational workloads

39. Distributed rendering
40. Monte Carlo simulation
41. PageRank and iterative graph algorithms
42. Bayesian optimization
43. Large-scale media transcoding

## 7. Infrastructure and runtime

44. CI/CD build graph
45. Distributed test runner
46. Financial SQL reconciliation
47. Large feature DAG with hundreds of operations
48. Distributed checkpoint recovery
49. Worker failure and resource exhaustion
50. Concurrent jobs and cancellation

## Test scenarios

Run each applicable scenario against the [storage model](storage.md) and [performance gates](requirements.md#python-parity). Compare edited and recovered results with a clean run, including order, identities, port counts and branch outcome.

| Workloads | What to exercise |
| --- | --- |
| All | Cold run, full hit, code change, append, update, delete, single-cell edit, index loss, replay, resource limits and concurrent runs |
| TTS, ASR and media | Change a label without reading audio. Replace one clip, reuse duplicate content, pass blob handles through and measure the first downstream iterator item. |
| Collection, annotation and RAG | Pin remote versions, change a projected field, move a key, delete a parent and refresh one expanded child. Verify origin grants and rollback. |
| Training and RL | Record sampled policies, independent iterator cursors, RNG, optimizer and actor state. Crash between checkpoint and publication. Check a changed loop stop. |
| SQL and reconciliation | Compare incremental joins and one-sided cogroups with clean results. Exercise duplicate matches and an overlay outside the base statistics. |
| Recovery and concurrency | Block an upload, cancel one subscriber, lose a peer, race a pin against GC and restore a verified export on a clean host. |

Use the [50B-row tests](requirements.md#scale-verification) for large workloads. Report logical rows, physical files and peak memory separately. Use finite source snapshots for live workloads. Measure continuous ingestion and synchronized training collectives separately when supported. Independent ranks alone do not exercise collectives.
