"""A joined two-node cluster. Each independent input has its own branch."""

import re
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from adapter import Project
from fixture import project
from incremental import OPS, PIPE


class Many(Project):
    def __init__(self, resources):
        cli = resources.enter_context(project(None, None, PIPE, OPS, nodes=2))
        super().__init__(cli, "many")
        self.procs = {"server": cli.server}
        self.close = resources.close
        self.name = "many"
        self.times = {}

    def project(self):
        return self

    def run_lane(self, lane, target, tag=None):
        branch = Path(lane).stem
        start = self.cli("run", "pipeline.tlane:t", "--detach", branch=branch)
        run_id = start["run_id"]

        def wait(timeout):
            result = self.cli("wait", run_id, timeout=timeout, branch=branch)
            # Terminal journals carry the coordinator's timestamps, in seconds.
            self.times[run_id] = dict(submitted=datetime.fromtimestamp(result["submitted"], timezone.utc),
                                      finished=datetime.fromtimestamp(result["updated"], timezone.utc))
            return SimpleNamespace(status=result["status"], id=run_id)

        return SimpleNamespace(wait=wait, id=run_id)

    def sql(self, query):
        assert "submitted, finished FROM fg.jobs" in query
        ids = re.findall(r"'([^']+)'", query)
        return pa.Table.from_pylist([self.times[key] for key in ids])
