"""Fresh-process commands for opening the catalog and reading wide inputs."""

import base64
import json
import subprocess
import sys
import time
from pathlib import Path

from fixture import project, TL


def build(path, tables, versions):
    count = int(tables)
    declarations = [f"type T{i} {{ key id: str\n x: int }}\nexternal t{i}: T{i}" for i in range(count)]
    with project(None,None,"\n".join(declarations)+"\n","",persistent=path) as cli:
        for i in range(count):
            for j in range(int(versions)//count):
                row = json.dumps(dict(id=str(j),x=j))
                cli("edit",f"pipeline.tlane:t{i}","append",branch="main",stdin=row)


def read(path, start):
    repo = Path(path) / "repo"
    cmd = [TL,"--json","sql","SELECT * FROM tables","--branch","main"]
    result = subprocess.check_output(cmd,cwd=repo)
    print(time.perf_counter()-start, len(result.splitlines()))


def definition(kind):
    if kind == "wide":
        schema = "\n".join(f"    c{i}: int" for i in range(1000))
        op = "def total(xs: list[int]) -> int:\n    return sum(xs)\n"
        args = "[" + ", ".join(f"inputs.c{i}" for i in range(1000)) + "]"
    else:
        schema = "    b: bytes"
        op = "def total(b: bytes) -> int:\n    return len(b)\n"
        args = "inputs.b"
    source = f"""from "ops.py" import total
type Record {{
    id: str
{schema}
}}
external inputs: Record
let t = inputs extend {{ y = total({args}) }}
"""
    return source, op


def inputs(kind):
    if kind == "wide":
        names = [f"c{j}" for j in range(1000)]
        for lo in range(0,10000,1000):
            yield "\n".join(json.dumps(dict(id=str(i), **dict.fromkeys(names,i%251)),
                                      separators=(",",":")) for i in range(lo,lo+1000))
    else:
        for i in range(20):
            binary = base64.b64encode(bytes([i])*(100<<20)).decode()
            yield json.dumps(dict(id=str(i),b=binary))


def wide(kind, path, phase):
    with project(None,None,*definition(kind),persistent=path) as cli:
        if phase == "inputs":
            for rows in inputs(kind):
                cli("edit","pipeline.tlane:inputs","append",stdin=rows,branch="main")
            return
        start = time.perf_counter()
        job = cli("run","pipeline.tlane:t",branch="main",timeout=100)
        assert job["status"] == "succeeded",job
        print(time.perf_counter()-start)


def launch(operation):
    script = f"import sys,time; start=time.perf_counter(); sys.path.insert(0,{str(Path(__file__).parent)!r})\n"
    params = "*sys.argv[1:]" if operation == "build" else "sys.argv[1], start"
    return script + f"import stores; stores.{operation}({params})"


if __name__ == "__main__":
    wide(*sys.argv[1:])
