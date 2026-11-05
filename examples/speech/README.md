The acceptance project: a speech pipeline written against the Fieldgraph API, and the
framework-free library it calls. `tests/test_speech.py` runs the pipeline in test mode with
CPU stand-ins for the models; real runs need the datasets, models and worker
environments.

| File | What |
| --- | --- |
| [pipeline.py](pipeline.py) | Full speech pipeline (YouTube + HF → classifiers, G2P → TTS/ASR) |
| [rl.py](rl.py) | Async actor-learner RL: a pipeline with a feedback loop |
| [library/](library) | Real, framework-free speech functions |
| [settings.py](settings.py) | Config values, models, HF datasets |
| [envs/](envs) | uv projects for the pipeline's workers, one `uv.lock` each |
| [INTEGRATIONS.txt](INTEGRATIONS.txt) | How to install and call the library, and what is validated |
| [tests/](tests) | `python -m unittest discover -s tests -v` |
