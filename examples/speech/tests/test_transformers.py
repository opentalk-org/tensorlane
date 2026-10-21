"""Offline integration checks using tiny real Transformers architectures."""
import importlib.util
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from library import g2p
from library.learning import drain
from library.types import Checkpoint, G2PExample, Model, RLExample


@unittest.skipUnless(importlib.util.find_spec("transformers"), "Transformers extra not installed")
class TransformersTests(unittest.TestCase):
    def test_g2p_supervised_rl_and_inference(self):
        import torch
        from transformers import ByT5Tokenizer, T5Config, T5ForConditionalGeneration
        torch.set_num_threads(1)
        with tempfile.TemporaryDirectory() as folder:
            tokenizer = ByT5Tokenizer()
            tokenizer.save_pretrained(folder)
            net = T5ForConditionalGeneration(T5Config(
                vocab_size=len(tokenizer), d_model=16, d_ff=32, num_layers=1,
                num_decoder_layers=1, num_heads=2, pad_token_id=0,
                eos_token_id=1, decoder_start_token_id=0, dropout_rate=0.,
            ))
            net.save_pretrained(folder)
            checkpoint = Checkpoint(Model("transformers-g2p", folder, config={"max_new_tokens": 4}))
            _, trained = drain(g2p.train_supervised([G2PExample("a", "hi", ["h", "i"])],
                                                    checkpoint, .001, 1, 42))
            self.assertEqual(trained.step, 1)
            output = g2p.Phonemizer(trained, "en")(["hi", "a longer text"])
            self.assertEqual(len(output), 2)
            self.assertIsInstance(output[0], list)
            # This test isolates policy-gradient execution; actual CTC checked below.
            def reward(audio, phonemes):
                return -float(len(phonemes))
            initial_rl = replace(trained, state=None)
            _, result = drain(g2p.train_rl([RLExample("a", "hi", None)], initial_rl, reward, .001, 1, 42))
            self.assertTrue(result.state.is_file())

    def test_whisper_training(self):
        import torch
        import soundfile as sf
        import numpy as np
        from transformers import (WhisperConfig, WhisperForConditionalGeneration,
                                  WhisperFeatureExtractor, WhisperTokenizer, WhisperProcessor)
        from transformers.models.gpt2.tokenization_gpt2 import bytes_to_unicode
        from library.files import inspect_audio
        from library.training import asr
        from library.types import ASRExample
        torch.set_num_threads(1)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            vocab = {token: i for i, token in enumerate(bytes_to_unicode().values())}
            for token in ("<|endoftext|>", "<|startoftranscript|>", "<|notimestamps|>"):
                vocab[token] = len(vocab)
            (path/"vocab.json").write_text(json.dumps(vocab))
            (path/"merges.txt").write_text("#version: 0.2\n")
            tokenizer = WhisperTokenizer(str(path/"vocab.json"), str(path/"merges.txt"), predict_timestamps=True)
            extractor = WhisperFeatureExtractor(chunk_length=1)
            WhisperProcessor(extractor, tokenizer).save_pretrained(folder)
            config = WhisperConfig(vocab_size=len(tokenizer), d_model=16, encoder_layers=1,
                decoder_layers=1, encoder_attention_heads=2, decoder_attention_heads=2,
                encoder_ffn_dim=32, decoder_ffn_dim=32, max_source_positions=50,
                max_target_positions=32, pad_token_id=vocab["<|endoftext|>"],
                bos_token_id=vocab["<|endoftext|>"], eos_token_id=vocab["<|endoftext|>"],
                decoder_start_token_id=vocab["<|startoftranscript|>"],
                suppress_tokens=[], begin_suppress_tokens=[])
            WhisperForConditionalGeneration(config).save_pretrained(folder)
            sf.write(path/"audio.wav", np.sin(np.arange(8000)/10).astype("float32")*.1, 16000)
            example = ASRExample("a", inspect_audio(path/"audio.wav"), "hi")
            items, final = drain(asr([example], [example], Checkpoint(Model("whisper-training", folder)),
                                     .001, 1, 42))
            self.assertTrue(final.state.is_file())
            self.assertTrue(any(getattr(m, "name", None) == "validation/loss" for m in items))
            # Prepared features (asr.features) give the same input as computing them in the loss.
            from library.asr import features
            prepared = dict(id="a", audio=example.audio, text="hi",
                            features=features([example.audio], Model("whisper", folder))[0])
            _, from_features = drain(asr([prepared], [], Checkpoint(Model("whisper-training", folder)),
                                         .001, 1, 42))
            a = WhisperForConditionalGeneration.from_pretrained(final.model.location).state_dict()
            b = WhisperForConditionalGeneration.from_pretrained(from_features.model.location).state_dict()
            self.assertTrue(all(torch.equal(a[k], b[k]) for k in a))

    def test_phoneme_ctc_alignment(self):
        import math
        import torch
        import soundfile as sf
        import numpy as np
        from transformers import (Wav2Vec2Config, Wav2Vec2ForCTC, Wav2Vec2FeatureExtractor,
                                  Wav2Vec2PhonemeCTCTokenizer, Wav2Vec2Processor)
        from library.files import inspect_audio
        torch.set_num_threads(1)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            (path/"vocab.json").write_text(json.dumps({"<pad>": 0, "<s>": 1, "</s>": 2, "<unk>": 3, "h": 4, "i": 5}))
            tokenizer = Wav2Vec2PhonemeCTCTokenizer(str(path/"vocab.json"), do_phonemize=False)
            feature = Wav2Vec2FeatureExtractor(sampling_rate=8000, return_attention_mask=True)
            Wav2Vec2Processor(feature, tokenizer).save_pretrained(folder)
            model = Wav2Vec2ForCTC(Wav2Vec2Config(vocab_size=6, hidden_size=16,
                num_hidden_layers=1, num_attention_heads=2, intermediate_size=32,
                conv_dim=(8, 8, 8), conv_stride=(5, 2, 2), conv_kernel=(10, 3, 3),
                num_conv_pos_embedding_groups=2, pad_token_id=0, mask_time_prob=0.))
            model.save_pretrained(folder)
            sf.write(path/"audio.wav", np.sin(np.arange(8000)/10).astype("float32")*.1, 8000)
            audio = inspect_audio(path/"audio.wav")
            spec = Model("transformers-phoneme-ctc", folder)
            self.assertTrue(math.isfinite(g2p.alignment_loss(audio, ["h", "i"], spec)))
            self.assertEqual(g2p.alignment_loss(audio, ["unknown-phone"], spec), 100.)
            self.assertEqual(g2p.AlignmentReward(spec)(audio, ["unknown-phone"]), -100.)


if __name__ == "__main__":
    unittest.main()
