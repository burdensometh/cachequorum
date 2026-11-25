"""Loopback control client and process lifecycle for the CacheQuorum demonstration."""

import contextlib
from dataclasses import dataclass
import hashlib
import http.client
import json
from pathlib import Path
import random
import subprocess
import tempfile
import time
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict
    data: bytes

    def json(self):
        return json.loads(self.data)

    def require(self, *allowed):
        if self.status not in allowed:
            raise AssertionError((self.status, allowed, self.data[:300]))
        return self


class Peer:
    def __init__(self, record):
        parsed = urlsplit(record["address"])
        self.host, self.port = parsed.hostname, parsed.port
        self.url, self.pid = record["address"], record["pid"]

    def connection(self):
        return http.client.HTTPConnection(self.host, self.port, timeout=8)

    def call(self, method, path, body=None, headers=None):
        with contextlib.closing(self.connection()) as conn:
            return exchange(conn, method, path, body, headers)


def exchange(conn, method, path, body=None, headers=None):
    headers = dict(headers or {})
    if body is not None and not isinstance(body, bytes):
        body = json.dumps(body, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    conn.request(method, path, body=body, headers=headers)
    response = conn.getresponse()
    return Response(response.status, dict((k.lower(), v) for k, v in response.getheaders()), response.read())


def artifact(key, generation, size=96 << 10):
    generator = random.Random(f"cachequorum-independent:{key}:{generation}")
    return generator.randbytes(size)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def verify_body(response, data, generation):
    if response.status != 200 or response.data != data:
        raise AssertionError((response.status, len(response.data), len(data)))
    assert response.headers["x-cq-generation"] == str(generation), response.headers
    assert response.headers["x-cq-sha256"] == sha(data), response.headers
    assert int(response.headers["x-cq-age-ms"]) >= 0, response.headers


def eventually(check, timeout=6):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError("observable condition did not occur before deadline")


class Lab:
    def __init__(self, binary):
        self.binary = str(Path(binary).resolve())
        self.tmp = tempfile.TemporaryDirectory(prefix="cachequorum-")
        self.root = Path(self.tmp.name)
        self.processes = []
        self.mirrors = {}

    def __enter__(self):
        try:
            for name in ("ash", "birch", "cedar"):
                self.mirrors[name] = self._start(name, "mirror", "--name", name)
            self.cache = self._start("cache", "cache", *[
                arg for name, peer in self.mirrors.items() for arg in ("--source", f"{name}={peer.url}")
            ])
        except BaseException:
            self.__exit__(*__import__("sys").exc_info())
            raise
        return self

    def _start(self, name, command, *opts):
        ready = self.root / f"{name}.json"
        with (self.root / f"{name}.log").open("wb") as log:
            process = subprocess.Popen(
                [self.binary, command, "--root", str(self.root / name), "--ready-file", str(ready), *opts],
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            )
        self.processes.append((process, name))

        def ready_data():
            if process.poll() is not None:
                raise AssertionError(f"{name} exited with code {process.returncode}")
            if ready.is_file():
                return json.loads(ready.read_text(encoding="utf-8"))
            return None

        peer = Peer(eventually(ready_data))
        assert peer.pid == process.pid
        return peer

    def __exit__(self, kind, error, traceback):
        for process, _ in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
        for process, name in reversed(self.processes):
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            if error is not None:
                print(f"{name} (exit {process.returncode})")
                print((self.root / f"{name}.log").read_text(errors="replace")[-4000:])
        self.tmp.cleanup()

    def publish(self, name, key, generation, data):
        peer = self.mirrors[name]
        response = peer.call("PUT", f"/control/artifacts/{key}/{generation}", data, {"X-Cq-SHA256": sha(data)})
        result = response.require(200, 201).json()
        assert result["sha256"] == sha(data) and result["generation"] == generation, result
        return result

    def profile(self, name, mode="ready", **extra):
        peer = self.mirrors[name]
        current = peer.call("GET", "/control/profile").require(200).json()
        return peer.call("PUT", "/control/profile", {
            "if_revision": current["revision"],
            "profile": dict(mode=mode, **extra),
        }).require(200).json()

    def policy(self, patch, *, note="lab runtime adjustment", **extra):
        current = self.cache.call("GET", "/ops/policy").require(200).json()
        updated = self.cache.call("PATCH", "/ops/policy", {
            "if_revision": current["revision"], "patch": patch, "note": note, **extra,
        }).require(200).json()
        assert updated["revision"] == current["revision"] + 1
        return updated

    def refresh(self, key):
        path = f"/ops/refresh/{key}?wait_ms=4000&force=true"
        return self.cache.call("POST", path).require(200).json()["result"]

    def mirror_stats(self):
        result = {}
        for name, peer in self.mirrors.items():
            lines = peer.call("GET", "/control/metrics").require(200).json()["series"]
            result[name] = {
                method: (
                    sum(line["count"] for line in lines if line["name"] == method),
                    sum(line["bytes"] for line in lines if line["name"] == method),
                )
                for method in ("HEAD", "GET")
            }
        return result

    def read(self, conn, key, query=""):
        return exchange(conn, "GET", f"/v1/artifacts/{key}{query}")

    def status(self):
        return self.cache.call("GET", "/ops/status").require(200).json()

    def idle(self):
        def drained():
            state = self.status()
            refresh = state["refresh"]
            return state if refresh["running"] == refresh["pending"] == 0 else None

        return eventually(drained)
