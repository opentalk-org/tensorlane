"""Ming in the built-in voices of Ming-3.0-TTS 0.5B: a take names one as
`voice.parameters["voice"]` ("US_Emma"), which the model reads as the `IP` field of its task
caption; no recording or speaker file is involved. The model, its spec and the generation
are those of `ming.py`; the caption is built by the task code of inclusionAI's repository.

The names are in the released weights: the checkpoint converted from them speaks them, and
a checkpoint trained on from it is not known to.

Status: run on CUDA with the checkpoint converted from the released weights, English:
US_Emma, UK_George and UK_Charlotte, 16 takes in one batch in 26 s with the load, the
500-character text included; word error rate 6%; median pitch 213, 108 and 232 Hz.
"""

from examples.speech.models.ming import batch_ming

TASKS = "inclusionAI/Ming-3.0-tts"
TASKS_COMMIT = "a39b80660bdc5a4394d5e1d41af6dbfd9c443a54"


def batch_ming_voices(spec, requests):
    """One audio per request, or the exception that take failed with."""
    import sys
    from dataclasses import replace

    from examples.speech.models.sources import checkout

    # `ming.py` imports `tts_tasks` and `prompt_contract` from this tree; last, behind every package.
    tasks = checkout(TASKS, TASKS_COMMIT)
    if tasks not in sys.path:
        sys.path.append(tasks)
    outputs, named = [None] * len(requests), []
    for at, request in enumerate(requests):
        name = request.voice.parameters.get("voice")
        if name:
            controls = {"ming": {"task": "IP", "controls": {"ip": name}}}
            named.append((at, replace(request, voice=replace(request.voice, parameters=controls))))
        else:
            outputs[at] = ValueError("A Ming built-in voice needs its name")
    if named:
        for (at, _), output in zip(named, batch_ming(spec, [request for _, request in named]), strict=True):
            outputs[at] = output
    return outputs


def synthesize_ming_voices(spec, request):
    (audio,) = batch_ming_voices(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_ming_voices.batch = batch_ming_voices
