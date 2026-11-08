"""Deployment on a cluster: a worker in its own uv environment, a host that accepts only
the ops its policy names, and a project whose store is the client's own bucket
(docs/features/workers.md, docs/features/auth.md). Cluster mode only."""

import json
import logging
import os
import pathlib
import subprocess
import sys

import boto3
from modes import FG, LocalCluster, raises
from moto.server import ThreadedMotoServer

import fieldgraph as fg


def six_version(x: int) -> str:  # runs in the worker's env: its six, its interpreter
    import six

    return f"{six.__version__} {sys.prefix}"


def host(x: int) -> str:
    return os.environ.get("FG_HOST_ID", "")


def run(p: fg.Project, check, tmp: pathlib.Path, mode: LocalCluster) -> None:
    # env=: a directory with pyproject.toml and uv.lock; the node builds it once per lockfile.
    env = tmp / "envs" / "six"
    env.mkdir(parents=True)
    (env / "pyproject.toml").write_text(
        '[project]\nname = "env-six"\nversion = "0"\nrequires-python = ">=3.11"\ndependencies = ["six==1.17.0"]\n'
    )
    subprocess.run(["uv", "lock", "--project", str(env)], check=True, capture_output=True)
    t = p.table("deploy", [{"id": "a", "x": 1}])
    sixer = fg.op(six_version)
    t["six"] = sixer(t.x)
    p.worker("sixer", ops=[sixer], env=str(env), memory="512MB")
    assert p.run(t.six).wait(300).status == "succeeded"
    [r] = p.sql("SELECT six FROM deploy").to_pylist()
    version, prefix = r["six"].split()
    check("p.worker(env=<dir with uv.lock>)", version == "1.17.0" and prefix != sys.prefix, r)

    # fg node --policy: this host runs `host` at its current key only, from its own copy.
    where = fg.op(host, name="host")
    policy = tmp / "policy.json"
    policy.write_text(json.dumps({"ops": {"host": [where._op_key]}, "envs": [None]}))
    mode.node("vetted", "--policy", str(policy), PYTHONPATH=str(pathlib.Path(__file__).parent))
    t["host"] = where(t.x)
    t["six_there"] = fg.op(six_version, name="six_there")(t.x)
    p.worker("vetted", ops=["six_there"], hosts="vetted", memory="512MB")
    with raises(Exception, match="no host accepts"):
        p.run(t.six_there)
    p.worker("vetted", ops=[where], hosts="vetted", memory="512MB")
    assert p.run(t.host).wait(120).status == "succeeded"
    check(
        "fg node --policy: the host runs the ops it accepts and refuses the rest",
        (got := p.sql("SELECT host FROM deploy").to_pylist()) == [{"host": "vetted"}],
        got,
    )

    # fg store set: the organization's own bucket holds the tables of each of its projects
    # (S3 here is moto).
    logging.getLogger("werkzeug").setLevel(logging.ERROR)  # one line per S3 request otherwise
    s3 = ThreadedMotoServer(port=0)
    s3.start()
    try:
        endpoint = "http://{}:{}".format(*s3.get_host_and_port())
        owner = {"AWS_ACCESS_KEY_ID": "owner", "AWS_SECRET_ACCESS_KEY": "owner"}
        owner |= {"AWS_ENDPOINT_URL": endpoint, "AWS_REGION": "us-east-1", "FG_STORE_SESSION_SECONDS": "900"}
        saved = {k: os.environ.get(k) for k in owner}
        os.environ.update(owner)  # the client and the coordinator use the owner's account
        bucket = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", **_keys(owner))
        bucket.create_bucket(Bucket="client-bucket")
        hosted = LocalCluster(tmp / "hosted", **owner)
        try:
            hosted.node("cpu", org="client", AWS_ACCESS_KEY_ID="", AWS_SECRET_ACCESS_KEY="")
            role = "arn:aws:iam::123456789012:role/fieldgraph"
            subprocess.run([FG, "store", "set", "client", "--role", role], env=hosted.base, check=True)
            os.environ["FG_TOKEN"] = hosted.token("client")
            c = fg.project("client", store="s3://client-bucket/client", cluster=hosted.address)
            nums = c.table("nums", [{"id": str(i), "x": i} for i in range(5)])
            nums["host"] = fg.op(host)(nums.x)
            assert c.run(nums.host).wait(120).status == "succeeded"
            keys = [
                o["Key"] for o in bucket.list_objects_v2(Bucket="client-bucket", Prefix="client/")["Contents"]
            ]
            check(
                "fg store set: the project's tables are in the client's bucket",
                any("nums.lance" in k for k in keys),
            )
        finally:
            hosted.close()
            for k, v in saved.items():
                os.environ.pop(k) if v is None else os.environ.__setitem__(k, v)
            os.environ["FG_CA"] = mode.ca
            mode.project(p.name)
    finally:
        s3.stop()


def _keys(env: dict) -> dict:
    return {
        "aws_access_key_id": env["AWS_ACCESS_KEY_ID"],
        "aws_secret_access_key": env["AWS_SECRET_ACCESS_KEY"],
    }
