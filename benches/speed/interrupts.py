"""The process receiving SIGINT is the actual foreground tl wait client."""

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

from adapter import ROOT, TABLE
from cluster import Cluster, OPS
from fixture import project, TL
from incremental import ROW_PIPE
from shape_cases import Job


def client(root, hosted):
    sys.path.insert(0,sys.argv[1])
    from waits import rows
    os.chdir(root)
    flags = ["--branch","ctrlc"]
    if hosted:
        flags.extend(["--store","origin:example"])
    data = "".join(json.dumps(row)+"\n" for row in rows(16))
    subprocess.run([TL,"--json","edit",ROOT,"append", *flags], input=data, text=True, check=True)
    job = json.loads(subprocess.check_output([TL,"--json","run",TABLE,"--detach",*flags]))
    Path(sys.argv[4]).write_text(job["run_id"])
    os.execv(TL,[str(TL),"wait",job["run_id"],*flags])


def bind(request, stack, patch):
    tmp = request.getfixturevalue("tmp_path")
    hosted = request.node.callspec.params["mode"] == "cluster"
    if hosted:
        cluster = Cluster(stack,tmp,"ctrlc")
        cluster.clients = cluster.nodes
        cluster.start("node-a")
        cli = cluster.cli
        patch.setattr(request.module,"cluster",lambda *a, **k: cluster)
        patch.setenv("TL_SERVER",cli.address)
        patch.setenv("TL_AUTH_TOKEN",cli.env["TL_AUTH_TOKEN"])
        patch.setattr(cluster, "job", lambda id: current(cli,id), raising=False)
    else:
        pipeline = ROW_PIPE.replace("plus","held").replace("  g: int\n","")
        cli = stack.enter_context(project(None,None,pipeline,OPS,output=tmp))
        client_project = SimpleNamespace(job=lambda id:current(cli,id))
        patch.setitem(vars(request.module.fg),"project",lambda *a, **k:client_project)
        client_project.sql = lambda q: leases(cli)
    patch.setenv("TL_BIN",str(TL))
    launch = f"import sys; sys.path.insert(0,{str(Path(__file__).parent)!r})\n"
    launch += f"import interrupts; interrupts.client({str(cli.repo)!r}, {hosted!r})"
    patch.setattr(request.module,"CLIENT",launch)


def current(cli,id):
    return Job(cli,"ctrlc",cli("status",id,branch="ctrlc"))


def leases(cli):
    import pyarrow as pa
    jobs = cli("sql","SELECT job FROM workers WHERE job IS NOT NULL",branch="ctrlc",many=True)
    return pa.Table.from_pylist([dict(leases=jobs)])
