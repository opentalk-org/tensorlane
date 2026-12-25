"""Fresh processes and fresh caches over one persistent S3 bucket."""

import atexit
import os
from contextlib import ExitStack
from types import SimpleNamespace
from urllib.parse import urlsplit

import pyarrow as pa

from adapter import PIPELINE, ROOT, Project
from fixture import project


class Probe(Project):
    def sql(self, query):
        sql = query.replace("FROM big", f'FROM "{ROOT}"')
        rows = self.cli("sql", sql, branch="big" if "FROM" in sql else "t", many=True)
        if "FROM" in sql:
            assert rows == [{"x": 123457}], rows
        else:
            assert len(rows) == 1
        return SimpleNamespace(to_arrow=lambda: pa.Table.from_pylist(rows))


def open_store(url, state):
    stack = ExitStack()
    atexit.register(stack.close)
    cli = stack.enter_context(project(os.environ["AWS_ENDPOINT"], urlsplit(url).netloc,
                                      PIPELINE.split("let t =")[0].split("\n", 1)[1], "", nodes=0, state=state))
    return Probe(cli, "probe")


class Recovery:
    def __init__(self, resources, endpoint, url):
        self.cli = resources.enter_context(
            project(endpoint, urlsplit(url).netloc, PIPELINE.split("let t =")[0].split("\n",1)[1], "", nodes=0)
        )
        self.procs = {"server": self.cli.server}
        self.extra = {}
        self.close = resources.close

    def server(self):
        self.procs["server"] = self.cli.start_server(**self.extra)

    def project(self):
        return Probe(self.cli, "restore")
