"""Private SDK endpoint. The launcher owns the lifetime of the assigned peer."""

import inspect
import json
import socket
import struct
import subprocess

from . import TensorlaneError

LIMIT = 64 << 20


def _signature(params):
    return inspect.Signature(
        inspect.Parameter(name, kind, default=None if optional else inspect.Parameter.empty)
        for name, kind, optional in params)


class Peer:
    def __init__(self, client, name):
        self.socket = socket.socket(socket.AF_UNIX)
        self.stream = self.socket.makefile("rb")
        self.process = subprocess.Popen(
            client._command("__actor", name, "--json"), cwd=client.repo,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def start(self, lifetime, resume):
        self.process.stdin.write((b"R" if resume else b"N") + lifetime)
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        peer = json.loads(line) if line else {}
        if "ticket" not in peer:
            self.process.stdin.close()
            detail = line or self.process.stderr.read()
            raise TensorlaneError(self.process.wait(), detail.decode().strip())
        self.socket.connect(peer["address"])
        self.socket.sendall(peer["ticket"].encode())
        self.position, = struct.unpack(">Q", self._read(8))
        tag, methods = self.receive()
        if tag != b"M" or not methods:
            raise RuntimeError("expected actor method signatures")
        self.signatures = {name: _signature(params) for name, params in methods.items()}

    def _read(self, size):
        body = self.stream.read(size)
        if len(body) != size:
            raise EOFError("actor disconnected")
        return body

    def send(self, tag, body):
        self.socket.sendall(struct.pack(">cI", tag, len(body)))
        self.socket.sendall(body)

    def receive(self):
        tag, size = struct.unpack(">cI", self._read(5))
        if not 0 < size <= LIMIT:
            raise ValueError("invalid actor reply size")
        return tag, json.loads(self._read(size))

    def interrupt(self):
        self.process.stdin.close()
        self.finish()

    def finish(self):
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def close(self):
        self.stream.close()
        self.socket.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process.stdin.close()
        self.process.stdout.close()
        self.process.stderr.close()
