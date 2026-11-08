# Fieldgraph in a container: the CUDA 12 runtime, Python 3.12 with the fieldgraph wheel (its
# `fg` script and the workers' Python) and uv for worker envs; workers of a client on another
# Python version run on that version, which the node builds with uv. A node joins a
# coordinator:
#   docker run --gpus all --network host -e FG_TOKEN=... -v /path/ca.pem:/ca.pem -e FG_CA=/ca.pem \
#     ghcr.io/indoxer/fieldgraph fg node --connect fg://coordinator:7333
# Its workers are processes in the same container, without cgroups of their own: the
# container's limits are the node's. `fg update` installs another version into /opt/fieldgraph;
# a recreated container starts on the image's and updates again. Built by
# .github/workflows/release.yml from the wheel in `dist/`: docker build -f deploy/docker/Dockerfile .
FROM nvidia/cuda:12.8.1-runtime-ubuntu24.04
LABEL org.opencontainers.image.source="https://github.com/Indoxer/fieldgraph"

COPY --from=ghcr.io/astral-sh/uv:0.13.0 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
COPY dist/*.whl /tmp/wheels/
RUN uv venv /opt/fieldgraph --python 3.12 \
    && VIRTUAL_ENV=/opt/fieldgraph uv pip install --no-cache /tmp/wheels/*.whl \
    && rm -rf /tmp/wheels
ENV PATH=/opt/fieldgraph/bin:$PATH FG_PYTHON=/opt/fieldgraph/bin/python FG_NO_CGROUP=1
