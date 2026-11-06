# The image container and pod workers start from when their env is a uv lockfile
# (`BASE_IMAGE` in features/workers/src/launch.rs): Python 3.13, the CUDA 12 runtime and the
# fieldgraph wheel. Built by .github/workflows/release.yml from the wheel in `dist/`:
#   docker build -f deploy/docker/Dockerfile .
FROM nvidia/cuda:12.8.1-runtime-ubuntu24.04
LABEL org.opencontainers.image.source="https://github.com/Indoxer/fieldgraph"

COPY --from=ghcr.io/astral-sh/uv:0.13.0 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
COPY dist/*.whl /tmp/wheels/
RUN uv venv /opt/fieldgraph --python 3.13 \
    && VIRTUAL_ENV=/opt/fieldgraph uv pip install --no-cache /tmp/wheels/*.whl \
    && rm -rf /tmp/wheels
ENV PATH=/opt/fieldgraph/bin:$PATH

CMD ["python", "-m", "fieldgraph.workers"]
