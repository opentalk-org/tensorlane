"""IndexTTS-2.5: bilibili's 0.97B autoregressive model with emotion control at 22.05 kHz,
Chinese, English, Japanese, Spanish and Arabic (no Polish: an unknown language code is read
as the model's "common" token), bilibili Model License, clones the voice of a reference
recording (no transcript used).

Status: run against the weights on CUDA (float32), English: 3.6 s per take, 0.5% word error
rate on 24 takes. The first take waits 31 s for the model, and 60 s more the first time an
environment builds the text normalizer's grammars.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.indextts import hub_cache_kept, index_takes

MODEL_ID = "IndexTeam/IndexTTS-2.5"
MODEL_REVISION = "c39ce5ba981572cb187443877ff559dfb246ce63"
WEIGHTS = "gpt.pth"
# The models the package looks for in `hf_cache` of the model directory: the name there,
# the repository, its revision and the files read.
AUXILIARY = (
    (
        "w2v-bert-2.0",
        "facebook/w2v-bert-2.0",
        "da985ba0987f70aaeb84a80f2851cfac8c697a7b",
        ["config.json", "preprocessor_config.json", "model.safetensors"],
    ),
    (
        "bigvgan",
        "nvidia/bigvgan_v2_22khz_80band_256x",
        "633ff708ed5b74903e86ff1298cf4a98e921c513",
        ["config.json", "bigvgan_generator.pt"],
    ),
    (
        "campplus_cn_common.bin",
        "funasr/campplus",
        "e4b6ede7ce16997aff4ae69fbca1f0175e2afede",
        ["campplus_cn_common.bin"],
    ),
)


@cache
def load_indextts25(model_id, revision, checkpoint):
    import torch

    with hub_cache_kept():
        from indextts.infer_v2_5 import IndexTTS2

    directory = _model_directory(model_id, revision, checkpoint)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    return IndexTTS2(
        cfg_path=f"{directory}/config.yaml",
        model_dir=directory,
        device=device,
        use_cuda_kernel=False,
        # The GPT's beam search takes 14% longer under bfloat16 autocast than in float32.
        use_bf16=False,
    )


def _model_directory(model_id, revision, checkpoint):
    """The published files, as links, with a checkpoint as the GPT's weights and the
    auxiliary models where the package looks for them. When they are missing there, the
    package copies the snapshot of w2v-BERT that the Hub cache holds, however few of its
    files that has, and downloads the newest CAM++ and BigVGAN into the model directory."""
    import os
    import tempfile

    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision)
    directory = tempfile.mkdtemp()
    for name in os.listdir(path):
        source = checkpoint if checkpoint is not None and name == WEIGHTS else os.path.join(path, name)
        os.symlink(source, os.path.join(directory, name))
    os.mkdir(os.path.join(directory, "hf_cache"))
    for name, repository, pinned, files in AUXILIARY:
        source = snapshot_download(repository, revision=pinned, allow_patterns=files)
        if files == [name]:
            source = os.path.join(source, name)
        os.symlink(source, os.path.join(directory, "hf_cache", name))
    return directory


def batch_indextts25(spec, requests):
    """One audio per request, or the exception that take failed with. IndexTTS generates
    one utterance per call, so the takes run in a loop."""
    model = load_indextts25(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return index_takes("IndexTTS-2.5", model, spec, requests, lambda request: {"lang": request.language})


def synthesize_indextts25(spec, request):
    (audio,) = batch_indextts25(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_indextts25.batch = batch_indextts25
