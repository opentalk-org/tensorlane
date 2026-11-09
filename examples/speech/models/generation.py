"""Pocket generation callbacks for Fieldgraph's synthesis operation."""

import json
import sys
from dataclasses import asdict
from functools import cache


@cache
def load_pocket(serialized):
    spec = json.loads(serialized)
    sys.path.insert(0, spec["source"])
    from .pocket import PocketCheckpoint

    return PocketCheckpoint(spec)


def _request(request):
    return dict(
        text=request.text,
        language=request.language,
        seed=request.seed,
        case_id=request.case_id,
        style=request.style,
        speaker=asdict(request.voice),
    )


def synthesize_pocket(spec, request):
    return load_pocket(json.dumps(spec, sort_keys=True))(_request(request))


def batch_pocket(spec, requests):
    return load_pocket(json.dumps(spec, sort_keys=True)).batch([_request(r) for r in requests])


synthesize_pocket.batch = batch_pocket
