"""ZipVoice: k2-fsa's 123M flow-matching model with a Vocos vocoder, Chinese and English,
no Polish, Apache 2.0. It clones the voice of a reference recording and needs its
transcript.

Status: run against the weights on CUDA, English: 1.0 s per take after an 8 s first take,
4% word error rate on 34 takes (1% without a one-word take of 0.2 s that is not heard).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "k2-fsa/ZipVoice"
MODEL_REVISION = "889dd609a42f0de9cf9aac335eae42677becb1b9"
WEIGHTS = "zipvoice/model.safetensors"
VOCODER_ID = "charactr/vocos-mel-24khz"
VOCODER_REVISION = "0feb3fdd929bcd6649e0e7c5a688cf7dd012ef21"
# ZipVoice is not an installable package: its repository, at this commit, goes on the path.
CODE_COMMIT = "2f7326fbfe999a3ad179e3f1af82a424d4a62819"


@cache
def load_zipvoice(model_id, revision, checkpoint):
    import json
    import sys
    from functools import partial

    import safetensors.torch
    import torch
    from huggingface_hub import hf_hub_download, snapshot_download

    sys.path.insert(0, checkout("k2-fsa/ZipVoice", CODE_COMMIT))
    from zipvoice.bin.infer_zipvoice import generate_sentence, get_vocoder
    from zipvoice.models.zipvoice import ZipVoice
    from zipvoice.tokenizer.tokenizer import EmiliaTokenizer
    from zipvoice.utils.feature import VocosFbank

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    with open(hf_hub_download(model_id, "zipvoice/model.json", revision=revision)) as file:
        config = json.load(file)
    tokenizer = EmiliaTokenizer(
        token_file=hf_hub_download(model_id, "zipvoice/tokens.txt", revision=revision)
    )
    model = ZipVoice(**config["model"], vocab_size=tokenizer.vocab_size, pad_id=tokenizer.pad_id)
    weights = hf_hub_download(model_id, WEIGHTS, revision=revision) if checkpoint is None else checkpoint
    safetensors.torch.load_model(model, weights)
    vocoder = get_vocoder(snapshot_download(VOCODER_ID, revision=VOCODER_REVISION))
    return partial(
        generate_sentence,
        model=model.to(device).eval(),
        vocoder=vocoder.to(device).eval(),
        tokenizer=tokenizer,
        feature_extractor=VocosFbank(),
        device=device,
        sampling_rate=config["feature"]["sampling_rate"],
    )


def batch_zipvoice(spec, requests):
    """One audio per request, or the exception that take failed with. `generate_sentence`
    batches the chunks of one text and writes one file, so the takes run in a loop."""
    import tempfile

    import soundfile
    import torch

    generate_sentence = load_zipvoice(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(num_step=16, guidance_scale=1.0, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        # Upstream turns gradients off in its command line only, not in `generate_sentence`.
        with tempfile.TemporaryDirectory() as folder, torch.inference_mode():
            generate_sentence(
                save_path=f"{folder}/take.wav",
                prompt_text=request.voice.reference_text,
                prompt_wav=str(request.voice.reference_audio),
                text=request.text,
                **settings,
            )
            samples, sample_rate = soundfile.read(f"{folder}/take.wav", dtype="float32")
        # The model predicts each chunk's duration: there is no generation cap to reach.
        return take("ZipVoice", samples, sample_rate)

    return each(requests, generate)


def synthesize_zipvoice(spec, request):
    (audio,) = batch_zipvoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_zipvoice.batch = batch_zipvoice
