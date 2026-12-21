"""Shared helpers for the extract steps: atomic writes and run manifests."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def write_manifest(path: Path, manifest: dict) -> None:
    atomic_write_bytes(path, json.dumps(manifest, indent=2, sort_keys=True).encode())


def read_manifest(path: Path) -> dict | None:
    return json.loads(path.read_text()) if path.exists() else None
