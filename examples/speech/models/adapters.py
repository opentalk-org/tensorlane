"""The adapters the benchmark runs checkpoints with, by the `name` of their rows in the
`mv_checkpoints` table. Pocket and Ming load local files: a deployment replaces their
`spec` with the paths on its workers (`dataclasses.replace(ADAPTERS["ming"], spec=...)`)."""

from examples.speech.benchmark.types import Adapter
from examples.speech.models import audio8, pocket_base
from examples.speech.models.ming import synthesize_ming
from examples.speech.models.pocket import synthesize_pocket

ADAPTERS = {
    "audio8-mlx": Adapter(
        audio8.synthesize_audio8,
        dict(model_id=audio8.MODEL_ID, revision=audio8.MODEL_REVISION),
        env="examples/speech/models/audio8_env",
        revision=audio8.MODEL_REVISION,
    ),
    "pocket-tts": Adapter(
        pocket_base.synthesize_pocket_base,
        {},
        env="examples/speech/models/pocket_base_env",
        languages=("en",),
        revision=pocket_base.MODEL_REVISION,
    ),
    "pocket": Adapter(synthesize_pocket),
    "ming": Adapter(synthesize_ming),
}
