"""Subprocess manager for Go control plane binaries (coordinator, dispatcher, detector)."""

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
    """Builds and manages coordinator, dispatcher, and detector subprocesses."""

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
        self.dispatcher: ManagedProcess | None = None
        self.detector: ManagedProcess | None = None

    def _base_env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = dict(os.environ)
        env["RETCON_SPANNER_PROJECT"] = self.project
        env["RETCON_SPANNER_INSTANCE"] = self.instance
        env["RETCON_DATABASE"] = self.database
        if extra:
            env.update(extra)
        return env

    def build(self, targets: tuple[str, ...] = ("coordinator", "dispatcher", "detector")) -> Path:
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

    def start_dispatcher(
        self,
        *,
        http_url: str,
        extra_args: list[str] | None = None,
        extra_env: dict[str, str] | None = None,
    ) -> ManagedProcess:
        bin_dir = self.build(("coordinator", "dispatcher", "detector"))
        env = self._base_env(extra_env)
        args = [str(bin_dir / "dispatcher")]
        if extra_args is not None:
            args.extend(extra_args)
        else:
            args.extend(["-sink", "http", "-sink-url", http_url])
        proc = subprocess.Popen(
            args,
            cwd=self.controlplane_dir,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        managed = ManagedProcess(name="dispatcher", proc=proc)
        managed.start_log_drain()
        self.dispatcher = managed
        return managed

    def start_detector(
        self,
        *,
        extra_args: list[str] | None = None,
        extra_env: dict[str, str] | None = None,
        disable_bigquery_archive: bool = True,
    ) -> ManagedProcess:
        bin_dir = self.build(("coordinator", "dispatcher", "detector"))
        env = self._base_env(extra_env)
        if disable_bigquery_archive:
            env.pop("RETCON_BIGQUERY_DATASET", None)
        args = [str(bin_dir / "detector")]
        if extra_args is not None:
            args.extend(extra_args)
        else:
            args.extend(["-heartbeat-ms", "1000"])
            if disable_bigquery_archive:
                args.extend(["-archive-dataset", ""])
        proc = subprocess.Popen(
            args,
            cwd=self.controlplane_dir,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        managed = ManagedProcess(name="detector", proc=proc)
        managed.start_log_drain()
        self.detector = managed
        return managed

    def dump_logs(self) -> str:
        parts = []
        for proc in (self.coordinator, self.dispatcher, self.detector):
            if proc is not None:
                parts.append(f"=== {proc.name} (rc={proc.proc.poll()}) ===\n{proc.logs()}")
        return "\n\n".join(parts)

    def stop_all(self) -> None:
        for proc in (self.detector, self.dispatcher, self.coordinator):
            if proc is not None:
                proc.stop()
        self.detector = None
        self.dispatcher = None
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
