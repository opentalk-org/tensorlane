"""What a project keeps: its storage, secrets and tokens."""

import json
import re
import time

SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


class Part:
    def __init__(self, db):
        self._db = db


class Storage(Part):
    def usage(self):
        return self._db.one("Storage", "Storage", {"Usage": {"branch": self._db.at}})

    def evicted(self, *, at=None):
        return self._db.one("Storage", "Storage", {"Evicted": {"commit": self._db._pinned(at)[1]}})

    def collect(self, *, dry_run=False, drop=None, policy=None, stamp=None, candidates=False):
        """Free space. A dry run only says what would go, and `candidates` adds those of the same dry run."""
        gc = {"dry_run": dry_run, "drop": drop, "policy": policy and json.dumps(policy), "stamp": stamp, "brief": not candidates, "branch": self._db.at}
        changes = self._db.many("Maintenance", "Change", {"Gc": gc}, read=dry_run)
        found = next(change["Collection"] for change in changes if "Collection" in change)
        return {**found, "candidates": [change["Candidate"] for change in changes if "Candidate" in change]} if candidates else found

    def candidates(self):
        return self.collect(dry_run=True, candidates=True)["candidates"]

    def policy(self):
        return self._db.one("Maintenance", "Change", {"Policy": None})["Policy"]

    def set_policy(self, policy):
        return self._db.one("Maintenance", "Change", {"Policy": json.dumps(policy)}, read=False)["Policy"]


class Secrets(Part):
    def list(self):
        return self._db.one("Secrets", "Secrets", "List", read=True)

    def get(self, name):
        return self._db.one("Secrets", "Secret", {"Get": {"name": name}}, read=True)

    def set(self, name, value):
        self._db.one("Secrets", "Done", {"Set": {"name": name, "value": value}})

    def remove(self, name):
        self._db.one("Secrets", "Done", {"Remove": {"name": name}})


class Tokens(Part):
    def list(self):
        return self._db.one("Tokens", "Tokens", "List", read=True)

    def create(self, name, *, preset=None, allow=None, branches=None, origins=(), expires=None, limits=None):
        """`{"token", "secret"}`. The secret is shown only here. `allow` maps a permission to its items, or to True for all."""
        access = {"allow": {permission: None if items is True else items for permission, items in (allow or {}).items()},
                  "origins": list(origins), "limits": limits or {}, **({"branches": branches} if branches else {})}
        if expires is not None:
            if not isinstance(expires, str) or not re.fullmatch(r"\d+[smhd]", expires):
                raise ValueError('expires is a number with s, m, h or d, such as "30d"')
            seconds = int(expires[:-1]) * SECONDS[expires[-1]]
            if seconds <= 0:
                raise ValueError("expires must be positive")
            access["expires_at_s"] = int(time.time()) + seconds
        return self._db.one("Tokens", "Token", {"Create": {"name": name, "preset": preset, "access": access}})

    def revoke(self, token):
        self._db.one("Tokens", "Done", {"Revoke": {"token": token}})
