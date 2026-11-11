"""The adapters the benchmark runs checkpoints with, by the `name` of their rows in the
`mv_checkpoints` table. Pocket and Ming load local files: a deployment replaces their
`spec` with the paths on its workers (`dataclasses.replace(ADAPTERS["ming"], spec=...)`)."""

from examples.speech.benchmark.types import Adapter
from examples.speech.models import audio8, audio8_fast, fish_s2, pocket_base
from examples.speech.models.ming import synthesize_ming
from examples.speech.models.pocket import synthesize_pocket

ADAPTERS = {
    "audio8-mlx": Adapter(
        audio8.synthesize_audio8,
        dict(model_id=audio8.MODEL_ID, revision=audio8.MODEL_REVISION),
        env="examples/speech/models/audio8_env",
        revision=audio8.MODEL_REVISION,
    ),
    "audio8-fast": Adapter(
        audio8_fast.synthesize_audio8_fast,
        dict(model_id=audio8_fast.MODEL_ID, revision=audio8_fast.MODEL_REVISION),
        env="examples/speech/models/audio8_fast_env",
        revision=audio8_fast.MODEL_REVISION,
    ),
    "fish-s2": Adapter(
        fish_s2.synthesize_fish_s2,
        dict(model_id=fish_s2.MODEL_ID, revision=fish_s2.MODEL_REVISION),
        env="examples/speech/models/fish_s2_env",
        revision=fish_s2.MODEL_REVISION,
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
