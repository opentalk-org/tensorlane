"""The adapters the benchmark runs checkpoints with, by the `name` of their rows in the
`mv_checkpoints` table. Pocket and Ming load local files: a deployment replaces their
`spec` with the paths on its workers (`dataclasses.replace(ADAPTERS["ming"], spec=...)`)."""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from examples.speech.benchmark import types
from examples.speech.models import (
    audio8,
    audio8_01b,
    audio8_fast,
    audio8_realistic,
    auk,
    auk_flash,
    breeze_tts2,
    chatterbox,
    chatterbox_turbo,
    coqui,
    cosyvoice,
    dia,
    dots_tts,
    dramabox,
    echo,
    f5tts,
    firered3,
    fish_15,
    fish_s2,
    higgs_v3,
    hojo_80m,
    indextts,
    indextts25,
    kittentts2,
    kokoro,
    longcat_1b,
    longcat_3p5b,
    luxtts,
    miotts_01b,
    miotts_06b,
    miratts,
    moss_tts_nano,
    omnivoice,
    openvoice,
    outetts,
    pocket_base,
    qwentts_17b,
    ribt,
    sopro,
    step_editx,
    styletts2,
    styletts2_pl,
    vibevoice_15b,
    voxcpm,
    wavtts,
    zipvoice,
    zonos,
    zonos3_mini,
)
from examples.speech.models.ming import synthesize_ming
from examples.speech.models.pocket import synthesize_pocket


@dataclass(frozen=True)
class Adapter(types.Adapter):
    """An adapter that says which voices its model speaks in. `clones`: it speaks in the
    voice of a reference recording. `voices`: the names of the model's built-in voices
    per language; a take in one gets its name as `voice.parameters["voice"]`."""

    clones: bool = True
    voices: Mapping[types.Language, tuple[str, ...]] = field(default_factory=dict)


def published(module, languages=("pl", "en"), env=None):
    """The adapter of a model run from its published revision, in its own environment or
    the one it shares with another model."""
    name = module.__name__.rsplit(".", 1)[1]
    return Adapter(
        getattr(module, f"synthesize_{name}"),
        dict(model_id=module.MODEL_ID, revision=module.MODEL_REVISION),
        env=f"examples/speech/models/{env or name}_env",
        languages=languages,
        revision=module.MODEL_REVISION,
    )


ADAPTERS = {
    "audio8-mlx": Adapter(
        audio8.synthesize_audio8,
        dict(model_id=audio8.MODEL_ID, revision=audio8.MODEL_REVISION),
        env="examples/speech/models/audio8_env",
        revision=audio8.MODEL_REVISION,
    ),
    "audio8-fast": published(audio8_fast),
    "fish-s2": published(fish_s2),
    "omnivoice": published(omnivoice),
    "echo": published(echo, languages=("en",)),
    "dots-tts": published(dots_tts),
    "longcat-1b": published(longcat_1b, languages=("en",)),
    "fish-15": published(fish_15),
    "kittentts2": published(kittentts2),
    "f5tts": published(f5tts, languages=("en",)),
    "cosyvoice": published(cosyvoice, languages=("en",)),
    "moss-tts-nano": published(moss_tts_nano),
    "hojo-80m": published(hojo_80m, languages=("en",), env="hojo_40m"),
    "indextts25": published(indextts25, languages=("en",)),
    "audio8-realistic": published(audio8_realistic, env="audio8_fast"),
    "sopro": published(sopro, languages=("en",)),
    "voxcpm": published(voxcpm),
    "audio8-01b": published(audio8_01b, languages=("en",), env="audio8_fast"),
    "higgs-v3": published(higgs_v3),
    "miratts": published(miratts, languages=("en",)),
    "zipvoice": published(zipvoice, languages=("en",)),
    "luxtts": published(luxtts, languages=("en",)),
    "coqui": published(coqui),
    "chatterbox-turbo": published(chatterbox_turbo, languages=("en",), env="chatterbox"),
    "qwentts-17b": published(qwentts_17b, languages=("en",)),
    "breeze-tts2": published(breeze_tts2, languages=("en",)),
    "chatterbox": published(chatterbox),
    "longcat-3p5b": published(longcat_3p5b, languages=("en",), env="longcat_1b"),
    "vibevoice-15b": published(vibevoice_15b, languages=("en",)),
    "miotts-06b": published(miotts_06b, languages=("en",), env="miotts_01b"),
    "miotts-01b": published(miotts_01b, languages=("en",)),
    "dia": published(dia, languages=("en",)),
    "step-editx": published(step_editx, languages=("en",)),
    "wavtts": published(wavtts, languages=("en",)),
    "kokoro": replace(
        published(kokoro, languages=("en",)),
        clones=False,
        voices={"en": ("af_heart", "af_bella", "am_fenrir", "am_michael")},
    ),
    "ribt": published(ribt, languages=("en",)),
    "styletts2": published(styletts2, languages=("en",)),
    "zonos3-mini": published(zonos3_mini, languages=("en",)),
    "openvoice": published(openvoice, languages=("en",)),
    "auk-flash": published(auk_flash, languages=("en",), env="auk"),
    "auk": published(auk, languages=("en",)),
    "zonos": published(zonos),
    "dramabox": published(dramabox, languages=("en",)),
    "firered3": published(firered3),
    "indextts2": published(indextts, languages=("en",)),
    "outetts": published(outetts),
    # A checkpoint of the owner's: its row's file is the model, there is no published revision.
    "styletts2-pl": Adapter(
        styletts2_pl.synthesize_styletts2_pl,
        {},
        env="examples/speech/models/styletts2_pl_env",
        languages=("pl",),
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
