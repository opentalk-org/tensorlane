"""The adapters the benchmark runs checkpoints with, by the `name` of their rows in the
`mv_checkpoints` table. Pocket, Ming and Beetle load local files: a deployment replaces their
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
    auroratts,
    breeze_tts2,
    chatterbox,
    chatterbox_turbo,
    coqui,
    coqui_speakers,
    cosyvoice,
    dia,
    dots_tts,
    dramabox,
    echo,
    elevenlabs,
    f5tts,
    firered3,
    fish_15,
    fish_s2,
    higgs_v3,
    hojo_40m,
    hojo_40m_batch,
    hojo_80m,
    indextts,
    indextts25,
    inflect_micro,
    inflect_nano,
    kittentts,
    kittentts08,
    kittentts2,
    kokoro,
    lfm2_audio,
    lfm3_audio,
    linnet,
    longcat_1b,
    longcat_3p5b,
    luxtts,
    magpie,
    maya1,
    melotts,
    metavoice,
    miotts_01b,
    miotts_06b,
    miratts,
    moss_tts_nano,
    moss_tts_nano_voices,
    omnivoice,
    openvoice,
    outetts,
    parler,
    phonon_31m,
    piper,
    pocket_base,
    qwentts_06b,
    qwentts_17b,
    reverb,
    ribt,
    sanotts_amy,
    sanotts_heart_nano,
    scyllasband,
    soprano,
    sopro,
    step_editx,
    styletts2,
    styletts2_pl,
    supertonic,
    supratts,
    vaniq,
    vibevoice_15b,
    vibevoice_realtime,
    voxcpm,
    voxtral,
    wavtts,
    woof,
    zipvoice,
    zonos,
    zonos3_mini,
)
from examples.speech.models.beetle import synthesize_beetle
from examples.speech.models.ming import synthesize_ming
from examples.speech.models.pocket import synthesize_pocket


@dataclass(frozen=True)
class BuiltIn:
    """A built-in voice of a model. A take in it gets `parameters` as `voice.parameters`:
    `{"voice": name}` unless given; a voice made from a text description gives
    `{"voice": <description>}`. `voice` is the only key: `voices.parameters` is one struct
    column, and another key would change the inputs of every stored take with parameters.
    `recording` is the file name of a clip the model's authors ship, which the take gets
    as its reference with `text`, its transcript; `text` is None for a model that clones
    from audio alone."""

    name: str
    parameters: Mapping[str, types.JSONValue] | None = None
    recording: str | None = None
    text: str | None = None

    def __post_init__(self):
        if not self.name:
            raise ValueError("A built-in voice needs a name")
        if self.text is not None and self.recording is None:
            raise ValueError(f"{self.name}: a transcript needs its recording")


@dataclass(frozen=True)
class Adapter(types.Adapter):
    """An adapter that says which voices its model speaks in. `clones`: it speaks in the
    voice of every reference recording, or of the reference voices whose ids it names.
    `voices`: the model's built-in voices per language, each a `BuiltIn` or a name, which
    stands for `BuiltIn(name)`."""

    clones: bool | frozenset[str] = True
    voices: Mapping[types.Language, tuple[str | BuiltIn, ...]] = field(default_factory=dict)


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
    "audio8-fast": replace(
        published(audio8_fast),
        voices={
            "en": (
                BuiltIn(
                    "cross_enref_zh_01",
                    recording="audio8_fast/cross_enref_zh_01",
                    text="The bakery opened before sunrise, and the first trays of bread were already cooling beside the window.",
                ),
                BuiltIn(
                    "cross_enref_zh_02",
                    recording="audio8_fast/cross_enref_zh_02",
                    text="I left the spare keys beside the blue notebook, just in case you arrive before I get home.",
                ),
                BuiltIn(
                    "multilingual_en_01",
                    recording="audio8_fast/multilingual_en_01",
                    text="The room is quiet now. Take a slow breath, close your eyes, and let the day fade gently away.",
                ),
            ),
            "pl": (
                BuiltIn(
                    "multilingual_pl_01",
                    recording="audio8_fast/multilingual_pl_01",
                    text="Ale co by było, gdyby zamiast tego zadać banalne pytanie: drogi przyjacielu, a jakie kwiaty najbardziej lubi twoja żona?",
                ),
            ),
        },
    ),
    "fish-s2": replace(
        published(fish_s2),
        voices={
            "en": (
                BuiltIn(
                    "sampled-en",
                    recording="fish_s2/sampled_en",
                    text="Your complaint has been accepted for review. We will inform you of the outcome by email.",
                ),
            ),
            "pl": (
                BuiltIn(
                    "sampled-pl",
                    recording="fish_s2/sampled_pl",
                    text="Reklamacja została przyjęta do rozpatrzenia. O wyniku poinformujemy pana pocztą elektroniczną.",
                ),
            ),
        },
    ),
    "omnivoice": replace(
        published(omnivoice),
        voices={
            "en": (
                BuiltIn(
                    "sampled-en",
                    recording="omnivoice/sampled_en",
                    text="Your complaint has been accepted for review. We will inform you of the outcome by email.",
                ),
            ),
            "pl": (
                BuiltIn(
                    "sampled-pl",
                    recording="omnivoice/sampled_pl",
                    text="Reklamacja została przyjęta do rozpatrzenia. O wyniku poinformujemy pana pocztą elektroniczną.",
                ),
            ),
        },
    ),
    "echo": replace(
        published(echo, languages=("en",)),
        voices={
            "en": (
                BuiltIn("EARS_p004", recording="echo/EARS_p004", text=None),
                BuiltIn("EARS_p028", recording="echo/EARS_p028", text=None),
                BuiltIn("Expresso_calm", recording="echo/Expresso_calm", text=None),
            ),
        },
    ),
    "dots-tts": published(dots_tts),
    "longcat-1b": published(longcat_1b, languages=("en",)),
    "fish-15": published(fish_15),
    "kittentts2": replace(
        published(kittentts2),
        voices={
            "en": ("Bruno", "Bella", "Kiki"),
            "pl": ("PolishNewsAnchor", "PolishBabciaPierogi", "PolishMountainGuide"),
        },
    ),
    "reverb": replace(
        published(reverb),
        voices={"en": ("en_female_narrator", "en_male_narrator_1"), "pl": ("pl_male_standard",)},
    ),
    "f5tts": replace(
        published(f5tts, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "basic_ref_en",
                    recording="f5tts/basic_ref_en",
                    text="Some call me nature, others call me mother nature.",
                ),
            ),
        },
    ),
    "cosyvoice": published(cosyvoice, languages=("en",)),
    "moss-tts-nano": published(moss_tts_nano),
    "hojo-80m": published(hojo_80m, languages=("en",), env="hojo_40m"),
    "indextts25": replace(
        published(indextts25, languages=("en",)),
        voices={
            "en": (
                BuiltIn("voice_01", recording="indextts25/voice_01", text=None),
                BuiltIn("voice_02", recording="indextts25/voice_02", text=None),
            ),
        },
    ),
    "audio8-realistic": replace(
        published(audio8_realistic, env="audio8_fast"),
        voices={
            "en": (
                BuiltIn(
                    "cross_enref_zh_01",
                    recording="audio8_realistic/cross_enref_zh_01",
                    text="The bakery opened before sunrise, and the first trays of bread were already cooling beside the window.",
                ),
                BuiltIn(
                    "cross_enref_zh_02",
                    recording="audio8_realistic/cross_enref_zh_02",
                    text="I left the spare keys beside the blue notebook, just in case you arrive before I get home.",
                ),
                BuiltIn(
                    "multilingual_en_01",
                    recording="audio8_realistic/multilingual_en_01",
                    text="The room is quiet now. Take a slow breath, close your eyes, and let the day fade gently away.",
                ),
            ),
            "pl": (
                BuiltIn(
                    "multilingual_pl_01",
                    recording="audio8_realistic/multilingual_pl_01",
                    text="Ale co by było, gdyby zamiast tego zadać banalne pytanie: drogi przyjacielu, a jakie kwiaty najbardziej lubi twoja żona?",
                ),
            ),
        },
    ),
    "sopro": published(sopro, languages=("en",)),
    "voxcpm": replace(
        published(voxcpm),
        voices={
            "en": (
                BuiltIn(
                    "example",
                    recording="voxcpm/example",
                    text="Just by listening a few minutes a day, you'll be able to eliminate negative thoughts by conditioning your mind to be more positive.",
                ),
            ),
        },
    ),
    "audio8-01b": replace(
        published(audio8_01b, languages=("en",), env="audio8_fast"),
        voices={
            "en": (
                BuiltIn(
                    "cross_enref_zh_01",
                    recording="audio8_01b/cross_enref_zh_01",
                    text="The bakery opened before sunrise, and the first trays of bread were already cooling beside the window.",
                ),
                BuiltIn(
                    "cross_enref_zh_02",
                    recording="audio8_01b/cross_enref_zh_02",
                    text="I left the spare keys beside the blue notebook, just in case you arrive before I get home.",
                ),
                BuiltIn(
                    "multilingual_en_01",
                    recording="audio8_01b/multilingual_en_01",
                    text="The room is quiet now. Take a slow breath, close your eyes, and let the day fade gently away.",
                ),
            ),
        },
    ),
    "higgs-v3": replace(
        published(higgs_v3),
        voices={
            "en": (
                BuiltIn(
                    "male-voice",
                    recording="higgs_v3/male-voice",
                    text="Hey, Adam here. Let's create something that feels real, sounds human, and connects every time.",
                ),
            ),
        },
    ),
    "miratts": published(miratts, languages=("en",)),
    "zipvoice": published(zipvoice, languages=("en",)),
    "luxtts": published(luxtts, languages=("en",)),
    "coqui": published(coqui),
    "chatterbox-turbo": replace(
        published(chatterbox_turbo, languages=("en",), env="chatterbox"),
        voices={
            "en": ("default",),
        },
    ),
    "qwentts-17b": replace(
        published(qwentts_17b, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "clone",
                    recording="qwentts_17b/clone",
                    text="Okay. Yeah. I resent you. I love you. I respect you. But you know what? You blew it! And thanks to you.",
                ),
            ),
        },
    ),
    "breeze-tts2": replace(
        published(breeze_tts2, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "sampled-en",
                    recording="breeze_tts2/sampled_en",
                    text="Your complaint has been accepted for review. We will inform you of the outcome by email.",
                ),
            ),
        },
    ),
    "chatterbox": replace(
        published(chatterbox),
        voices={
            "en": ("default",),
        },
    ),
    "longcat-3p5b": published(longcat_3p5b, languages=("en",), env="longcat_1b"),
    "vibevoice-15b": replace(
        published(vibevoice_15b, languages=("en",)),
        voices={
            "en": (
                BuiltIn("Carter", recording="vibevoice_15b/Carter", text=None),
                BuiltIn("Frank", recording="vibevoice_15b/Frank", text=None),
                BuiltIn("Maya", recording="vibevoice_15b/Maya", text=None),
            ),
        },
    ),
    "miotts-06b": replace(
        published(miotts_06b, languages=("en",), env="miotts_01b"),
        voices={
            "en": (
                BuiltIn("en_ref1", recording="miotts_06b/en_ref1", text=None),
                BuiltIn("en_ref2", recording="miotts_06b/en_ref2", text=None),
            ),
        },
    ),
    "miotts-01b": replace(
        published(miotts_01b, languages=("en",)),
        voices={
            "en": (
                BuiltIn("en_ref1", recording="miotts_01b/en_ref1", text=None),
                BuiltIn("en_ref2", recording="miotts_01b/en_ref2", text=None),
            ),
        },
    ),
    "dia": published(dia, languages=("en",)),
    "step-editx": replace(
        published(step_editx, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "zero_shot_en_prompt",
                    recording="step_editx/zero_shot_en_prompt",
                    text="His political stance was conservative, and he was particularly close to margaret thatcher.",
                ),
                BuiltIn(
                    "en_happy_prompt",
                    recording="step_editx/en_happy_prompt",
                    text="You know, I just finished that big project and feel so relieved. Everything seems easier and more colorful, what a wonderful feeling!",
                ),
            ),
        },
    ),
    "wavtts": replace(
        published(wavtts, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "basic_ref_en",
                    recording="wavtts/basic_ref_en",
                    text="Some call me nature, others call me mother nature.",
                ),
            ),
        },
    ),
    "kokoro": replace(
        published(kokoro, languages=("en",)),
        clones=False,
        voices={"en": ("af_heart", "af_bella", "am_fenrir", "am_michael")},
    ),
    "ribt": published(ribt, languages=("en",)),
    "styletts2": replace(
        published(styletts2, languages=("en",)),
        voices={
            "en": (
                BuiltIn("LJSpeech_00001", recording="styletts2/LJSpeech_00001", text=None),
                BuiltIn("LibriTTS_1789", recording="styletts2/LibriTTS_1789", text=None),
                BuiltIn("LibriTTS_696", recording="styletts2/LibriTTS_696", text=None),
            ),
        },
    ),
    "zonos3-mini": published(zonos3_mini, languages=("en",)),
    "openvoice": replace(
        published(openvoice, languages=("en",)),
        voices={
            "en": (
                BuiltIn("example_reference", recording="openvoice/example_reference", text=None),
                BuiltIn("demo_speaker0", recording="openvoice/demo_speaker0", text=None),
                BuiltIn("demo_speaker1", recording="openvoice/demo_speaker1", text=None),
            ),
        },
    ),
    "auk-flash": replace(
        published(auk_flash, languages=("en",), env="auk"),
        voices={
            "en": (
                BuiltIn(
                    "ref",
                    recording="auk_flash/ref",
                    text="As he sat in his bench gazing calmly at the rector's shrewd, harsh face, his mind wound itself in and out of the curious questions proposed to it.",
                ),
            ),
        },
    ),
    "auk": replace(
        published(auk, languages=("en",)),
        voices={
            "en": (
                BuiltIn(
                    "ref",
                    recording="auk/ref",
                    text="As he sat in his bench gazing calmly at the rector's shrewd, harsh face, his mind wound itself in and out of the curious questions proposed to it.",
                ),
            ),
        },
    ),
    "zonos": replace(
        published(zonos),
        voices={
            "en": (BuiltIn("exampleaudio", recording="zonos/exampleaudio", text=None),),
        },
    ),
    "dramabox": published(dramabox, languages=("en",)),
    "firered3": published(firered3),
    "indextts2": replace(
        published(indextts, languages=("en",)),
        voices={
            "en": (
                BuiltIn("voice_01", recording="indextts/voice_01", text=None),
                BuiltIn("voice_02", recording="indextts/voice_02", text=None),
            ),
        },
    ),
    "outetts": replace(
        published(outetts),
        voices={
            "en": ("en-female-1-neutral",),
        },
    ),
    "soprano": replace(
        published(soprano, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "supratts": replace(
        published(supratts, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "auroratts": replace(
        published(auroratts, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "inflect-nano": replace(
        published(inflect_nano, languages=("en",), env="inflect_micro"),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "inflect-micro": replace(
        published(inflect_micro, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "sanotts-amy": replace(
        published(sanotts_amy, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "sanotts-heart-nano": replace(
        published(sanotts_heart_nano, languages=("en",), env="sanotts_amy"),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "vaniq": replace(
        published(vaniq, languages=("en",)),
        clones=False,
        voices={
            "en": ("default",),
        },
    ),
    "parler": replace(
        published(parler, languages=("en",)),
        clones=False,
        voices={
            "en": (
                BuiltIn(
                    "expressive_female",
                    parameters={
                        "voice": "A female speaker delivers a slightly expressive and animated speech with a moderate speed and pitch. The recording is of very high quality, with the speaker's voice sounding clear and very close up."
                    },
                ),
                BuiltIn(
                    "jon",
                    parameters={
                        "voice": "Jon's voice is monotone yet slightly fast in delivery, with a very close recording that almost has no background noise."
                    },
                ),
                BuiltIn(
                    "slow_male",
                    parameters={
                        "voice": "A male speaker with a monotone and high-pitched voice is delivering his speech at a really low speed in a confined environment."
                    },
                ),
            ),
        },
    ),
    "maya1": replace(
        published(maya1, languages=("en",)),
        clones=False,
        voices={
            "en": (
                BuiltIn(
                    "warm_male",
                    parameters={
                        "voice": "Realistic male voice in the 30s age with american accent. Normal pitch, warm timbre, conversational pacing."
                    },
                ),
                BuiltIn(
                    "event_host",
                    parameters={
                        "voice": "Female, in her 30s with an American accent and is an event host, energetic, clear diction"
                    },
                ),
                BuiltIn(
                    "podcast_host",
                    parameters={
                        "voice": "Realistic male voice in the 30s age with a american accent. Normal pitch, warm timbre, conversational pacing, neutral tone delivery at med intensity, podcast Domain, podcast_host role, neutral delivery"
                    },
                ),
            ),
        },
    ),
    "kittentts08": replace(
        published(kittentts08, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "Jasper",
                "Bella",
                "Leo",
            ),
        },
    ),
    "kittentts": replace(
        published(kittentts, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "expr-voice-2-m",
                "expr-voice-2-f",
                "expr-voice-5-m",
            ),
        },
    ),
    "melotts": replace(
        published(melotts, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "EN-US",
                "EN-Default",
                "EN-BR",
            ),
        },
    ),
    "hojo-40m-batch": replace(
        Adapter(
            hojo_40m_batch.synthesize_hojo_40m_batch,
            dict(model_id=hojo_40m.MODEL_ID, revision=hojo_40m.MODEL_REVISION),
            env="examples/speech/models/hojo_40m_env",
            languages=("en",),
            revision=hojo_40m.MODEL_REVISION,
        ),
        clones=False,
        voices={
            "en": (
                "hojo_en_m_02",
                "hojo_en_f_01",
                "hojo_en_m_01",
            ),
        },
    ),
    "scyllasband": replace(
        published(scyllasband, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "tuesday",
                "ariadne",
                "gwen",
            ),
        },
    ),
    "phonon-31m": replace(
        published(phonon_31m, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "default",
                "Easton",
                "Zoey",
            ),
        },
    ),
    "linnet": replace(
        published(linnet, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "linnet-en-f1",
                "linnet-en-m1",
            ),
        },
    ),
    "woof": replace(
        published(woof, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "juno",
                "mira",
            ),
        },
    ),
    "coqui-speakers": replace(
        Adapter(
            coqui_speakers.synthesize_coqui_speakers,
            dict(model_id=coqui.MODEL_ID, revision=coqui.MODEL_REVISION),
            env="examples/speech/models/coqui_env",
            languages=("en", "pl"),
            revision=coqui.MODEL_REVISION,
        ),
        clones=False,
        voices={
            "en": (
                "Ana Florence",
                "Claribel Dervla",
                "Andrew Chipper",
            ),
            "pl": (
                "Ana Florence",
                "Claribel Dervla",
                "Andrew Chipper",
            ),
        },
    ),
    "moss-tts-nano-voices": replace(
        Adapter(
            moss_tts_nano_voices.synthesize_moss_tts_nano_voices,
            dict(model_id=moss_tts_nano.MODEL_ID, revision=moss_tts_nano.MODEL_REVISION),
            env="examples/speech/models/moss_tts_nano_env",
            languages=("en",),
            revision=moss_tts_nano.MODEL_REVISION,
        ),
        clones=False,
        voices={
            "en": (
                "Ava",
                "Adam",
                "Trump",
            ),
        },
    ),
    "metavoice": replace(
        published(metavoice, languages=("en",)),
        clones=True,
        voices={
            "en": (
                BuiltIn("Bria", recording="metavoice/repo_bria.mp3", text=None),
                BuiltIn("Alex", recording="metavoice/cdn_alex.mp3", text=None),
                BuiltIn("Jacob", recording="metavoice/cdn_jacob.wav", text=None),
            ),
        },
    ),
    "supertonic": replace(
        published(supertonic, languages=("en", "pl")),
        clones=False,
        voices={
            "en": (
                "M1",
                "F1",
                "M2",
            ),
            "pl": (
                "M1",
                "F1",
                "M2",
            ),
        },
    ),
    "piper": replace(
        published(piper, languages=("en", "pl")),
        clones=False,
        voices={
            "en": (
                "en_US-lessac-medium",
                "en_US-ryan-high",
                "en_US-hfc_female-medium",
            ),
            "pl": (
                "pl_PL-gosia-medium",
                "pl_PL-bass-high",
                "pl_PL-darkman-medium",
            ),
        },
    ),
    "lfm3-audio": replace(
        published(lfm3_audio, languages=("en", "pl")),
        clones=False,
        voices={
            "en": (
                "female",
                "male",
            ),
            "pl": (
                "female",
                "male",
            ),
        },
    ),
    "qwentts-06b": replace(
        published(qwentts_06b, languages=("en",), env="qwentts_17b"),
        clones=False,
        voices={
            "en": (
                "ryan",
                "aiden",
            ),
        },
    ),
    "voxtral": replace(
        published(voxtral, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "casual_male",
                "neutral_female",
                "neutral_male",
            ),
        },
    ),
    "magpie": replace(
        published(magpie, languages=("en",)),
        clones=False,
        voices={
            "en": (
                "Aria",
                "Jason",
                "Sofia",
            ),
        },
    ),
    "lfm2-audio": replace(
        published(lfm2_audio, languages=("en",)),
        clones=False,
        voices={"en": ("US female", "US male", "UK female")},
    ),
    "vibevoice-realtime": replace(
        published(vibevoice_realtime, languages=("en",), env="vibevoice_15b"),
        clones=False,
        voices={"en": ("en-Emma_woman", "en-Carter_man", "en-Grace_woman")},
    ),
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
    **{
        key: Adapter(
            elevenlabs.synthesize_elevenlabs,
            dict(model_id=model_id),
            env="examples/speech/models/elevenlabs_env",
            revision=model_id,
            # Every reference voice but the private recordings-main, which is not uploaded to the service,
            # and Filip Kosior (aee221d6…), whose clone the service refuses until the speaker verifies it.
            clones=frozenset(
                {
                    "2eb58ef61106eb2606ba",
                    "6ca731ef083a0a4dbf4e",
                    "b058c716c3e7e40cb0d0",
                    "badd13d6214895ff135c",
                    "ec5c5075bad41d3d1191",
                    "fbc61a54103efaad84c9",
                    "57849bdf4a6fa826346f",
                    "f45d1b4009f2e4da3777",
                    "0b6400e3f9f647ee539b",
                }
            ),
            # Premade voices of the account, verified for Polish and English: Alice, Liam.
            voices={
                language: (
                    BuiltIn("Alice", {"voice": "Xb7hH8MSUJpSbSDYk0k2"}),
                    BuiltIn("Liam", {"voice": "TX3LPaxmHKxFdv7VOQHJ"}),
                )
                for language in ("pl", "en")
            },
        )
        for key, model_id in (("elevenlabs-v4-turbo", "eleven_v4_turbo"), ("elevenlabs-v3", "eleven_v3"))
    },
    "pocket": Adapter(synthesize_pocket),
    "ming": Adapter(synthesize_ming),
    "beetle": Adapter(synthesize_beetle, env="examples/speech/benchmark/worker_env", processes=2),
}
