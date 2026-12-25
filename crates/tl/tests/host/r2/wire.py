"""Loopback S3 with independent operation counts and SigV4 verification."""

from collections import Counter
import contextlib
import hashlib
import hmac
from io import BytesIO
import logging
import os
import secrets
import threading
from urllib.parse import parse_qsl, quote

# The standalone test never consults account profiles or remote services.
for name in list(os.environ):
    if name.startswith(("AWS_", "MOTO_", "S3_", "TL_R2_")):
        del os.environ[name]
os.environ.update(
    AWS_EC2_METADATA_DISABLED="true",
    AWS_SHARED_CREDENTIALS_FILE=os.devnull,
    AWS_CONFIG_FILE=os.devnull,
    NO_PROXY="*",
    no_proxy="*",
    S3_IGNORE_SUBDOMAIN_BUCKETNAME="true",
)

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from moto.server import create_backend_app
from werkzeug.serving import make_server

logging.getLogger("werkzeug").disabled = True


def digest(body):
    return hashlib.sha256(body).hexdigest()


def mac(key, message):
    return hmac.digest(key, message.encode(), "sha256")


def valid_signature(env, access, secret, body):
    """Moto can skip authentication. Check the signature on the actual HTTP request."""
    args = parse_qsl(env["QUERY_STRING"], keep_blank_values=True)
    if "HTTP_AUTHORIZATION" in env:
        scheme, params = env["HTTP_AUTHORIZATION"].split(None, 1)
        tokens = dict(field.strip().split("=", 1) for field in params.split(","))
        when = env["HTTP_X_AMZ_DATE"]
        payload = digest(body)
    else:
        tokens = {k.removeprefix("X-Amz-"): v for k, v in args if k.startswith("X-Amz-")}
        args = [(k, v) for k, v in args if k != "X-Amz-Signature"]
        scheme, when = tokens["Algorithm"], tokens["Date"]
        required = {
            "GET": "host;if-match;range",
            "PUT": "content-length;host;if-none-match",
        }[env["REQUEST_METHOD"]]
        # A part cannot create an object. Its signed destination is one
        # upload and ordinal. Completion must carry the object precondition.
        if env["REQUEST_METHOD"] == "PUT" and dict(args).get("uploadId"):
            part = int(dict(args)["partNumber"])
            if not 1 <= part <= 10000 or not body:
                return False
            required = "content-length;host"
        if tokens["SignedHeaders"] != required or not 1 <= int(tokens["Expires"]) <= 900:
            return False
        payload = "UNSIGNED-PAYLOAD"
    if scheme != "AWS4-HMAC-SHA256":
        return False
    identity, date, region, service, end = tokens["Credential"].split("/")
    if identity != access or service != "s3" or end != "aws4_request" or when[:8] != date:
        return False
    query = "&".join(sorted(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in args))
    path = env["RAW_URI"].split("?", 1)[0]
    names = tokens["SignedHeaders"].split(";")
    if "host" not in names or sorted(names) != names:
        return False
    headers = ""
    for field in names:
        key = field.upper().replace("-", "_")
        if key not in ("CONTENT_TYPE", "CONTENT_LENGTH"):
            key = "HTTP_" + key
        headers += field + ":" + " ".join(env[key].split()) + "\n"
    if env.get("HTTP_X_AMZ_CONTENT_SHA256", payload) != payload:
        return False
    request = "\n".join([env["REQUEST_METHOD"], path, query, headers, tokens["SignedHeaders"], payload])
    scope = "/".join([date, region, service, end])
    text = "\n".join([scheme, when, scope, digest(request.encode())])
    key = ("AWS4" + secret).encode()
    for part in (date, region, service, end):
        key = mac(key, part)
    return hmac.compare_digest(mac(key, text).hex(), tokens["Signature"])


def verify(env, access, secret):
    size = int(env.get("CONTENT_LENGTH") or "0")
    assert 0 <= size <= 16 << 20
    body = env["wsgi.input"].read(size) if size else b""
    if size:
        env["wsgi.input"] = BytesIO(body)
    try:
        # A wrong-key control for every request.
        assert not valid_signature(env, access, secret + "-wrong", body)
        return valid_signature(env, access, secret, body)
    except (ValueError, KeyError, TypeError):
        return False


class Recorder:
    """Count on arrival, including requests that fail before a response."""

    def __init__(self):
        self.app = create_backend_app("s3")
        self.access = "TEST" + secrets.token_hex(8).upper()
        self.secret = secrets.token_hex(20)
        self.trace = []
        self.lock = threading.Lock()

    def __call__(self, env, start_response):
        event = dict(
            method=env["REQUEST_METHOD"],
            path=env["PATH_INFO"],
            query=bool(env["QUERY_STRING"]),
            params=sorted((k, v) for k, v in parse_qsl(env["QUERY_STRING"]) if not k.startswith("X-Amz-")),
            match=env.get("HTTP_IF_MATCH"),
            none=env.get("HTTP_IF_NONE_MATCH"),
            range=env.get("HTTP_RANGE"),
            sent=env.get("CONTENT_LENGTH"),
            status=0,
        )
        event["signed"] = verify(env, self.access, self.secret)
        with self.lock:
            self.trace.append(event)

        def finish(status, headers, *args):
            fields = {k.lower(): v for k, v in headers}
            with self.lock:
                event.update(
                    status=int(status.split()[0]),
                    etag=fields.get("etag"),
                    returned=fields.get("content-length"),
                    content_range=fields.get("content-range"),
                )
            return start_response(status, headers, *args)

        return self.app(env, finish)

    def cut(self, phase):
        with self.lock:
            events, self.trace = self.trace, []
        print(phase, [(r["method"], r["status"]) for r in events])
        assert all(r.get("signed") for r in events), "invalid SigV4 signature"
        return events

    def env(self, bucket):
        return dict(
            TL_R2_ENDPOINT=self.endpoint,
            TL_R2_BUCKET=bucket,
            TL_R2_ACCESS_KEY_ID=self.access,
            TL_R2_SECRET_ACCESS_KEY=self.secret,
        )

    def bucket(self, new=True):
        name = "tl-test-" + secrets.token_hex(8)
        if new:
            self.client.create_bucket(Bucket=name)
            result, = self.cut("create test bucket")
            assert result["status"] == 200
        return name

    def verify_safe(self, raw):
        if self.access.encode() in raw or self.secret.encode() in raw:
            raise AssertionError("ephemeral credential exposure")


@contextlib.contextmanager
def serve():
    wire = Recorder()
    server = make_server("127.0.0.1", 0, wire, threaded=True)
    wire.endpoint = "http://127.0.0.1:" + str(server.server_port)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        wire.client = boto3.client(
            "s3",
            endpoint_url=wire.endpoint,
            region_name="us-east-1",
            aws_access_key_id=wire.access,
            aws_secret_access_key=wire.secret,
            config=Config(
                signature_version="s3v4",
                retries={"max_attempts": 0},
                proxies={},
                s3={"addressing_style": "path"},
                connect_timeout=2,
                read_timeout=5,
            ),
        )
        yield wire
    finally:
        server.shutdown()
        thread.join(timeout=3)
        server.server_close()


def count(data, get=0, put=0):
    assert Counter(x["method"] for x in data) == Counter(GET=get, PUT=put), "request budget"


def check(data, bucket, objects):
    prefix = "/" + bucket + "/"
    for r in data:
        assert r["path"].startswith(prefix) and len(r["path"]) > len(prefix), "wrong bucket"
        assert r["method"] in ("PUT", "GET") and not r["query"], "unbudgeted request"
        assert r["etag"] and r["etag"].startswith('"'), "invalid object generation"
        key = r["path"][len(prefix):]
        if r["method"] == "PUT":
            assert r["none"] == "*", "unconditional PUT"
            assert key not in objects, "duplicate install"
            assert r["status"] == 200 and int(r["sent"]) > 0
            objects[key] = r["etag"]
        else:
            assert r["match"] and r["match"] == objects[key], "GET generation"
            assert r["etag"] == objects[key]
            assert r["range"] and r["range"].startswith("bytes=")
            assert r["status"] == 206 and r["content_range"] and int(r["returned"]) > 0


def controls(wire):
    bucket = wire.bucket()
    key = "control"
    objects = {}
    common = dict(Bucket=bucket, Key=key)
    client = wire.client
    create = client.put_object(**common, Body=b"0123456789", IfNoneMatch="*")
    tag = create["ETag"]
    got = client.get_object(**common, Range="bytes=2-4", IfMatch=tag)
    assert got["Body"].read() == b"234"
    data = wire.cut("valid controls")
    count(data, get=1, put=1)
    check(data, bucket, objects)
    assert objects == {key: tag}
    for fault in ("unconditional PUT", "GET generation", "request budget"):
        if fault == "unconditional PUT":
            client.put_object(Bucket=bucket, Key="unsafe", Body=b"2")
        if fault == "GET generation":
            client.get_object(**common, Range="bytes=2-4")["Body"].read()
        if fault == "request budget":
            client.head_object(**common)
        data = wire.cut(fault)
        try:
            if fault == "request budget":
                count(data)
            else:
                check(data, bucket, objects)
        except AssertionError as exc:
            assert str(exc) == fault
        else:
            raise AssertionError(fault + " went undetected")
    for action in ("PUT", "GET"):
        try:
            if action == "PUT":
                client.put_object(**common, Body=b"changed", IfNoneMatch="*")
            else:
                client.get_object(**common, Range="bytes=1-2", IfMatch='"bad"')
        except ClientError as error:
            assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 412
        else:
            raise AssertionError("expected precondition failure " + action)
        rejected, = wire.cut("Boto3 precondition")
        assert rejected["status"] == 412
