# syntax=docker/dockerfile:1
# The CPU image is the default. For GPU nodes:
#   docker build --target cuda -t tensorlane:cuda . && docker run --gpus all tensorlane:cuda node …
# The image has no Rust toolchain. To run Rust operations, add the one in rust-toolchain.toml and a C linker.

FROM ghcr.io/astral-sh/uv:0.13.0 AS uv

# The version in rust-toolchain.toml, on the Debian of the images below.
FROM rust:1.99.1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY --exclude=**/target crates crates
COPY --exclude=**/.venv --exclude=**/node_modules --exclude=**/__pycache__ sdks sdks
# The Workbench inside `tl`.
COPY --exclude=**/node_modules ui ui
COPY editors/tree-sitter-tlane/queries editors/tree-sitter-tlane/queries
RUN cargo build --release --locked -p tl \
    && install -D target/release/tl /out/bin/tl
# In a directory of its own, so that `deps` holds what Rust operations link and nothing of `tl`.
RUN cargo build --release --locked -p rs-worker --target-dir target/sdk \
    && install -D -m 644 target/sdk/release/librs_worker.rlib /out/lib/tensorlane/librs_worker.rlib \
    && mkdir /out/lib/tensorlane/deps \
    && find target/sdk/release/deps \( -name '*.rlib' -o -name '*.so' \) -exec cp {} /out/lib/tensorlane/deps/ \;
# Workers start from this environment, so a cold start downloads nothing.
RUN UV_PROJECT_ENVIRONMENT=/opt/tensorlane/venv UV_PYTHON=/usr/bin/python3 UV_PYTHON_DOWNLOADS=never \
    uv sync --locked --project sdks/python --no-dev --extra worker --no-editable --compile-bytecode

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git python3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 tensorlane \
    && install -d -o tensorlane -g tensorlane /var/lib/tensorlane
COPY --from=uv /uv /usr/local/bin/uv
COPY --from=build /out/ /usr/local/
COPY --from=build /opt/tensorlane/venv /opt/tensorlane/venv
ENV TL_WORKER_PYTHON=/opt/tensorlane/venv/bin/python
USER tensorlane
WORKDIR /var/lib/tensorlane
ENTRYPOINT ["tl"]
CMD ["--help"]

# The container runtime of NVIDIA adds the driver and `nvidia-smi` of the host. The CUDA libraries come with the Python
# packages of a project, such as PyTorch, in the version that each was built for.
FROM runtime AS cuda
ENV NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES=compute,utility,video

FROM runtime AS cpu
