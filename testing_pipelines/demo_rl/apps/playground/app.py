"""Write an answer and see how the pipeline's own reward scores it, beside the model's.

  tl app run playground --port 8110                  # page on 8111, this machine only
  tl app run playground --port 8110 --host 0.0.0.0   # page on 8111, other machines too
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[1]), str(HERE.parents[3] / "sdks/python")]

import tensorlane as tl
from ops.train import RewardScorer

DB = tl.connect()
ANSWERS = """SELECT prompt_id, prompt, expected_keywords, response
FROM "pipeline.tlane:rollouts" ORDER BY prompt_id, candidate_idx"""
MAX_BODY = 200_000


def score(item: dict, keyword_weight: float) -> dict:
    """The reward and its parts, each from the pipeline's scorer with the other weight at 0."""
    def reward(length: float, keywords: float) -> float:
        return RewardScorer(length, keywords)(item["prompt"], item["response"], item["keywords"])
    length_weight, bonus = 1 - keyword_weight, reward(0, 0)
    return {"reward": reward(length_weight, keyword_weight), "bonus": bonus,
            "keywords": reward(0, keyword_weight) - bonus, "length": reward(length_weight, 0) - bonus}


class Handler(BaseHTTPRequestHandler):
    def send(self, code: int, kind: str, body: bytes):
        self.send_response(code)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def answer(self, make):
        try:
            self.send(200, "application/json", json.dumps(make()).encode())
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            self.send(400, "application/json", json.dumps({"error": f"bad request: {error!r}"}).encode())
        except Exception as error:
            self.send(502, "application/json", json.dumps({"error": str(error)}).encode())

    def do_GET(self):
        if self.path == "/":
            return self.send(200, "text/html; charset=utf-8", (HERE / "page.html").read_bytes())
        if self.path == "/answers":
            return self.answer(lambda: DB.sql(ANSWERS).all())
        self.send(404, "text/plain", b"not found")

    def do_POST(self):
        size = int(self.headers.get("Content-Length", 0))
        if self.path != "/score" or size > MAX_BODY:
            return self.send(404 if size <= MAX_BODY else 413, "text/plain", b"not accepted")
        body = self.rfile.read(size)

        def scores():
            ask = json.loads(body)
            weight = min(0.9, max(0.1, float(ask["keyword_weight"])))
            return [score(item, weight) for item in ask["items"]]
        self.answer(scores)

    def log_message(self, *_args):
        pass


if __name__ == "__main__":
    host, port = os.environ["HOST"], int(os.environ["PORT"])
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"playground listening on http://{host}:{server.server_port}", flush=True)
    server.serve_forever()
