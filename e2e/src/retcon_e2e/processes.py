"""Subprocess managers for local E2E binaries (coordinator and ``retcon-mcp``)."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self

import httpx


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class ManagedProcess:
    name: str
    proc: subprocess.Popen[str]
    _lines: list[str] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _reader: threading.Thread | None = None

    def start_log_drain(self) -> None:
        if self.proc.stdout is None:
            return

        def _drain() -> None:
            assert self.proc.stdout is not None
            for line in self.proc.stdout:
                with self._lock:
                    self._lines.append(line.rstrip("\n"))

        self._reader = threading.Thread(target=_drain, name=f"log-{self.name}", daemon=True)
        self._reader.start()

    def logs(self, tail: int = 80) -> str:
        with self._lock:
            return "\n".join(self._lines[-tail:])

    def stop(self, timeout: float = 8.0) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3.0)
        if self._reader is not None:
            self._reader.join(timeout=2.0)


class ControlPlaneStack:
    """Builds and manages control plane subprocesses (coordinator)."""

    def __init__(
        self,
        *,
        project: str,
        instance: str,
        database: str,
        controlplane_dir: Path | None = None,
    ) -> None:
        self.project = project
        self.instance = instance
        self.database = database
        self.controlplane_dir = controlplane_dir or (_repo_root() / "controlplane")
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        self._bin_dir: Path | None = None
        self._built_targets: set[str] = set()
        self.coordinator: ManagedProcess | None = None
        self.coordinator_url: str = ""

    def _base_env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = dict(os.environ)
        env["RETCON_SPANNER_PROJECT"] = self.project
        env["RETCON_SPANNER_INSTANCE"] = self.instance
        env["RETCON_DATABASE"] = self.database
        if extra:
            env.update(extra)
        return env

    def build(self, targets: tuple[str, ...] = ("coordinator",)) -> Path:
        if self._bin_dir is None:
            self._tmpdir = tempfile.TemporaryDirectory(prefix="retcon-e2e-bins-")
            self._bin_dir = Path(self._tmpdir.name)
        bin_dir = self._bin_dir
        for target in targets:
            if target in self._built_targets:
                continue
            out = bin_dir / target
            cmd = ["go", "build", "-o", str(out), f"./cmd/{target}"]
            res = subprocess.run(
                cmd,
                cwd=self.controlplane_dir,
                capture_output=True,
                text=True,
                check=False,
            )
            if res.returncode != 0:
                raise RuntimeError(f"Failed to build {target}: {res.stdout}\n{res.stderr}")
            self._built_targets.add(target)
        return bin_dir

    def start_coordinator(self, timeout: float = 20.0) -> str:
        bin_dir = self.build(("coordinator",))
        port = _free_port()
        env = self._base_env({"PORT": str(port)})
        proc = subprocess.Popen(
            [str(bin_dir / "coordinator")],
            cwd=self.controlplane_dir,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        managed = ManagedProcess(name="coordinator", proc=proc)
        managed.start_log_drain()
        self.coordinator = managed
        self.coordinator_url = f"http://127.0.0.1:{port}"

        deadline = time.monotonic() + timeout
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"coordinator exited early (rc={proc.returncode}):\n{managed.logs()}"
                )
            try:
                resp = httpx.get(f"{self.coordinator_url}/health", timeout=1.0)
                if resp.status_code == 200:
                    return self.coordinator_url
            except httpx.HTTPError as exc:
                last_err = exc
            time.sleep(0.15)
        raise TimeoutError(
            f"coordinator did not become healthy within {timeout}s ({last_err}):\n{managed.logs()}"
        )

    def dump_logs(self) -> str:
        if self.coordinator is None:
            return ""
        return f"=== {self.coordinator.name} (rc={self.coordinator.proc.poll()}) ===\n{self.coordinator.logs()}"

    def stop_all(self) -> None:
        if self.coordinator is not None:
            self.coordinator.stop()
        self.coordinator = None
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None
            self._bin_dir = None
            self._built_targets.clear()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.stop_all()


_MCP_STRIP_ENV_KEYS = (
    "RETCON_MCP_AUTH_MODE",
    "RETCON_MCP_AGENT_BINDINGS",
    "RETCON_MCP_TRANSPORT",
    "RETCON_MCP_TURN_TTL_SECONDS",
    "HOST",
    "PORT",
    "VIRTUAL_ENV",
)


class ManagedMCPServer:
    """Manages a loopback ``retcon-mcp`` HTTP subprocess for temporary test databases.

    Always binds to ``127.0.0.1`` with ``--transport http --auth-mode none``.
    Temporary test databases only — seed any required ``retcon.NamedQueries``
    rows before starting so the server registers them on startup.
    """

    HOST = "127.0.0.1"

    def __init__(
        self,
        *,
        project: str,
        instance: str,
        database: str,
        mcp_dir: Path | None = None,
        turn_ttl_seconds: int | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.project = project.strip()
        self.instance = instance.strip()
        self.database = database.strip()
        if not (self.project and self.instance and self.database):
            raise ValueError("project, instance, and database must be non-empty")
        if turn_ttl_seconds is not None and (
            isinstance(turn_ttl_seconds, bool) or turn_ttl_seconds <= 0
        ):
            raise ValueError(f"turn_ttl_seconds must be a positive int, got {turn_ttl_seconds!r}")
        self.mcp_dir = mcp_dir or (_repo_root() / "mcp")
        self.turn_ttl_seconds = turn_ttl_seconds
        self.timeout = timeout
        self.port: int = 0
        self.base_url: str = ""
        self.process: ManagedProcess | None = None

    @property
    def endpoint(self) -> str:
        """Full Streamable HTTP ``/mcp`` endpoint URL, or empty string before start."""
        return f"{self.base_url}/mcp" if self.base_url else ""

    def build_env(self) -> dict[str, str]:
        """Build subprocess environment pinned to the target database with auth env cleared."""
        env = dict(os.environ)
        for key in _MCP_STRIP_ENV_KEYS:
            env.pop(key, None)
        env["RETCON_SPANNER_PROJECT"] = self.project
        env["RETCON_SPANNER_INSTANCE"] = self.instance
        env["RETCON_DATABASE"] = self.database
        return env

    def build_command(self, port: int) -> list[str]:
        """Build the ``retcon-mcp`` loopback HTTP CLI invocation."""
        cmd = [
            "uv",
            "run",
            "--project",
            str(self.mcp_dir),
            "retcon-mcp",
            "--transport",
            "http",
            "--auth-mode",
            "none",
            "--host",
            self.HOST,
            "--port",
            str(port),
        ]
        if self.turn_ttl_seconds is not None:
            cmd.extend(["--turn-ttl-seconds", str(self.turn_ttl_seconds)])
        return cmd

    def start(self, timeout: float | None = None) -> str:
        """Launch ``retcon-mcp``, wait for ``GET /health``, and return its base URL."""
        if self.process is not None:
            raise RuntimeError("retcon-mcp already started")

        wait_timeout = self.timeout if timeout is None else timeout
        port = _free_port()
        proc = subprocess.Popen(
            self.build_command(port),
            cwd=self.mcp_dir,
            env=self.build_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        managed = ManagedProcess(name="retcon-mcp", proc=proc)
        managed.start_log_drain()
        self.process = managed
        self.port = port
        self.base_url = f"http://{self.HOST}:{port}"

        deadline = time.monotonic() + wait_timeout
        last_err: Exception | None = None
        try:
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    rc = proc.returncode
                    self.stop()
                    raise RuntimeError(f"retcon-mcp exited early (rc={rc}):\n{managed.logs()}")
                try:
                    resp = httpx.get(f"{self.base_url}/health", timeout=1.0)
                    if resp.status_code == 200 and resp.json() == {"status": "ok"}:
                        return self.base_url
                except (httpx.HTTPError, ValueError) as exc:
                    last_err = exc
                time.sleep(0.15)
        except BaseException:
            self.stop()
            raise

        self.stop()
        raise TimeoutError(
            f"retcon-mcp did not become healthy within {wait_timeout}s ({last_err}):\n"
            f"{managed.logs()}"
        )

    def logs(self, tail: int = 80) -> str:
        if self.process is None:
            return ""
        return self.process.logs(tail=tail)

    def dump_logs(self) -> str:
        if self.process is None:
            return ""
        return f"=== {self.process.name} (rc={self.process.proc.poll()}) ===\n{self.process.logs()}"

    def stop(self) -> None:
        if self.process is not None:
            self.process.stop()
        self.process = None

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, *args: object) -> None:
        self.stop()
