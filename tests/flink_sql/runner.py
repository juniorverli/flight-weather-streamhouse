"""Run a Flink SQL script in a stock Flink container (docker or podman) and parse tableau output."""

from __future__ import annotations

import os
import re
import shutil
import subprocess

from tests.conftest import ROOT


def flink_image() -> str:
    """The base image tag from docker/flink/Dockerfile, so tests and production cannot drift."""
    first = (ROOT / "docker/flink/Dockerfile").read_text()
    return re.search(r"^FROM (\S+apache/flink:\S+)", first, re.M).group(1)


def container_runtime() -> str | None:
    if os.environ.get("SKIP_FLINK_TESTS"):
        return None
    return shutil.which("docker") or shutil.which("podman")


FLINK_PROPERTIES = "\n".join(
    [
        "rest.address: localhost",
        "jobmanager.memory.process.size: 1024m",
        "taskmanager.memory.process.size: 1728m",
        "taskmanager.numberOfTaskSlots: 2",
        # The forecast joins add shuffles: the batch plan needs 512 network buffers, which the
        # default fraction of a small TaskManager does not provide.
        "taskmanager.memory.network.min: 128mb",
        "taskmanager.memory.network.max: 128mb",
        "parallelism.default: 1",
    ]
)

BOOT = (
    "cat > /tmp/test.sql && /opt/flink/bin/start-cluster.sh >/dev/null && "
    "until curl -fs localhost:8081/overview | grep -q '\"taskmanagers\":1'; do sleep 1; done && "
    "/opt/flink/bin/sql-client.sh -f /tmp/test.sql"
)


def run_script(script: str, timeout: int = 300) -> str:
    runtime = container_runtime()
    assert runtime, "no container runtime"
    proc = subprocess.run(
        [runtime, "run", "--rm", "-i", "-e", f"FLINK_PROPERTIES={FLINK_PROPERTIES}",
         flink_image(), "bash", "-c", BOOT],
        input=script, capture_output=True, text=True, timeout=timeout,
    )  # fmt: skip
    output = proc.stdout + proc.stderr
    if proc.returncode != 0 or re.search(r"\[ERROR\]|ParseException|ValidationException", output):
        raise AssertionError(f"Flink SQL failed (exit {proc.returncode}):\n{output[-4000:]}")
    return output


def parse_tables(output: str) -> list[list[dict[str, str]]]:
    """Every tableau result in the output, as a list of row dicts (NULL becomes None)."""
    tables, block = [], []
    for line in output.splitlines():
        if line.startswith(("+", "|")):
            block.append(line)
        elif block:
            tables.append(block)
            block = []
    if block:
        tables.append(block)
    parsed = []
    for block in tables:
        rows = [
            [c.strip() for c in line.strip().strip("|").split("|")]
            for line in block
            if line.startswith("|")
        ]
        if not rows:
            continue
        header, body = rows[0], rows[1:]
        parsed.append(
            [
                {h: (None if v == "<NULL>" else v) for h, v in zip(header, r, strict=True)}
                for r in body
            ]
        )
    return parsed
