# Benchmarks

`benches/` holds the micro- and cluster-level benchmarks backing Fieldgraph's performance claims.

## Running

```sh
# Rust benchmarks
cargo bench

# Simulated multi-node cluster benchmarks / sim acceptance tests
uv run --project next/python pytest -m sim next/tests
```

## Rules

- Report before-and-after numbers from `benches/` for every performance claim and every input class measured.
- Keep temporary benchmark outputs and stores outside the repository.
