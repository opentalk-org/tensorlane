"""Check corrections, sampling, speaker enrollments and listening ballots."""

import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from ..benchmark.speakers import compare_speakers
from ..models.audio.recordings import conditioning, recording_hash
from ..models.common.sampling import sample_seed
from ..models.speech.analysis.metrics import transcription
from .test_pipeline import query, table


class Takes(unittest.TestCase):
    def test_correct_one_reference_without_audio(self):
        requests = [
            {
                "variant_id": "a",
                "provider": "one",
                "revision": "r",
                "mode": "builtin",
                "language": "en",
                "prompt_id": str(i),
                "text": text,
                "seed": 17,
                "state": "verified",
            }
            for i, text in enumerate(["first word", "next"])
        ]
        heard = [
            {"variant_id": "a", "prompt_id": str(i), "seed": 17, "hypothesis": hyp}
            for i, hyp in enumerate(["first bird", "next"])
        ]

        def evaluate(source, fixes):
            corrections = pa.Table.from_pylist(
                fixes, schema=pa.schema([("prompt_id", pa.string()), ("expected", pa.string())])
            )
            targets = query(
                "accuracy", "targets", corrections=corrections, **{"inputs.prompts": table(source)}
            )
            rows = query("accuracy", "aligned", targets=targets, transcripts=table(heard)).to_pylist()
            fields = (
                "substitutions",
                "insertions",
                "deletions",
                "words",
                "char_edits",
                "characters",
                "truncated",
                "looping",
            )
            for row in rows:
                counts = transcription(row["expected"], row["hypothesis"], row["language"])
                row.update(zip(fields, counts, strict=True))
            wer = query("accuracy", "wer", errors=table(rows), **{"inputs.requests": table(source)})
            return {r["prompt_id"]: r for r in rows}, wer.to_pylist()[0]["wer"]

        base, rate = evaluate(requests, [])
        self.assertAlmostEqual(rate, 1 / 3)
        self.assertEqual((base, rate), evaluate(requests[::-1], []))
        corrected = [{"prompt_id": "0", "expected": "first bird"}]
        edited, rate = evaluate(requests, corrected)
        self.assertEqual(rate, 0)
        self.assertEqual([k for k in base if base[k] != edited[k]], ["0"])
        self.assertEqual(edited["0"]["hypothesis"], base["0"]["hypothesis"])
        clean = [dict(requests[0], text="first bird"), requests[1]]
        self.assertEqual((edited, rate), evaluate(clean, []))

    def test_reference_identity_ignores_path(self):
        with TemporaryDirectory() as root:
            a, b = Path(root) / "a.wav", Path(root) / "b.wav"
            a.write_bytes(b"same")
            b.write_bytes(b"same")
            self.assertEqual(recording_hash(a), recording_hash(b))
            b.write_bytes(b"changed")
            self.assertNotEqual(recording_hash(a), recording_hash(b))
            self.assertIsNone(recording_hash(None))

    def test_paired_draws(self):
        prompts = ["x", "y", "ł"]
        draws = [sample_seed(p, 17, "synthesis") for p in prompts]
        self.assertEqual(draws[::-1], [sample_seed(p, 17, "synthesis") for p in reversed(prompts)])
        self.assertEqual(
            len(set(draws + [sample_seed("x", 43, "synthesis"), sample_seed("x", 17, "utmos")])),
            5,
        )

    def test_reused_recording(self):
        path = Path(__file__)
        a, b, empty = conditioning([path, path, None])
        self.assertIs(a, b)
        self.assertIsNone(empty)
        self.assertEqual(
            recording_hash(path),
            sha256(path.read_bytes()).hexdigest(),
        )

    def test_stream_takes_with_optional_enrollment(self):
        ids = iter(["a", "b"])
        vectors = [[1.0, 0.0], [0.0, 1.0]]
        stream = compare_speakers(
            ids,
            iter([17, 43]),
            iter(vectors),
            iter(vectors),
            iter([0.0, None]),
            vectors[:1],
            vectors[1:],
        )
        first = next(stream)
        self.assertEqual((first.prompt_id, first.similarity, first.ecapa_similarity), ("a", 1.0, 0.0))
        self.assertEqual(list(ids), ["b"])
        rows = (["a"], [17], vectors[:1], vectors[:1], [None])
        (unpaired,) = compare_speakers(*map(iter, rows), [], [])
        self.assertIsNone(unpaired.similarity)
        self.assertIsNone(unpaired.ecapa_similarity)
        self.assertEqual(
            list(compare_speakers(*(iter([]) for _ in rows), vectors[:1], vectors[:1])),
            [],
        )
        for targets in [(vectors, vectors), ([], vectors[:1])]:
            with self.assertRaisesRegex(ValueError, "one pair"):
                list(compare_speakers(*map(iter, rows), *targets))

    def test_listening_checks_actual_takes_and_targets(self):
        variants = [
            {
                "variant_id": k,
                "language": "en",
                "mode": "clone",
                "speaker": "x",
                "target_hash": sha256(target).hexdigest(),
            }
            for k, target in [("a", b"ref1"), ("b", b"ref2")]
        ]
        clips = [{"variant_id": k, "prompt_id": "p", "seed": 17} for k in ("a", "b")]
        vote = {
            "sequence": 1,
            "dimension": "naturalness",
            "a": "a",
            "b": "b",
            "seed_a": 17,
            "seed_b": 17,
            "prompt_id": "p",
            "choice": "a",
        }
        ballots = [
            dict(vote, vote_id=str(i)) | change
            for i, change in enumerate(
                [
                    {},
                    {"seed_b": 43},
                    {"dimension": "similarity"},
                    {"b": "a"},
                    {"choice": "unknown"},
                ]
            )
        ]
        entrants = query(
            "listening",
            "entrants",
            **{"inputs.recordings": table(variants), "synthesis.takes": table(clips)},
        )
        decisions = query("listening", "ballots", votes=table(ballots), entrants=entrants)
        accepted = query("listening", "accepted", ballots=decisions)
        self.assertEqual(accepted.column("vote_id").to_pylist(), ["0"])
        self.assertEqual(
            {row["vote_id"]: row["rejection"] for row in decisions.to_pylist()},
            {
                "0": None,
                "1": "missing_audio",
                "2": "reference",
                "3": "unmatched",
                "4": "choice",
            },
        )

        variants[1]["target_hash"] = variants[0]["target_hash"]
        entrants = query(
            "listening",
            "entrants",
            **{"inputs.recordings": table(variants), "synthesis.takes": table(clips)},
        )
        decisions = query("listening", "ballots", votes=table([ballots[2]]), entrants=entrants)
        self.assertIsNone(decisions["rejection"][0].as_py())
