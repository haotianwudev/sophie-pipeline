"""Dataset readiness manifests and data-quality gates (Medallion ETL contract).

Each layer (bronze -> silver -> gold) writes a small JSON manifest atomically as its LAST step:

    <SOPHIE_QUANT_DATA>/_ready/<dataset>/<YYYY-MM-DD>.json

Downstream jobs and strategy scripts verify upstream manifests with `require_ready()` instead of assuming a
file is fresh or complete. Standard library only so both pipeline jobs and fixed-env strategy scripts can
import or load this file without extra dependencies.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

LAYERS = ("bronze", "silver", "gold")
DATASET_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SCHEMA_VERSION = 1


class ContractError(RuntimeError):
    """A dataset failed its data-quality gate or is not marked ready for the requested as-of date."""


def manifest_path(data_root: Path, dataset: str, asof: str) -> Path:
    if not DATASET_RE.fullmatch(dataset):
        raise ValueError(f"invalid dataset name {dataset!r}")
    if not DATE_RE.fullmatch(asof):
        raise ValueError(f"invalid asof date {asof!r}; expected YYYY-MM-DD")
    return Path(data_root) / "_ready" / dataset / f"{asof}.json"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _artifact_entry(data_root: Path, item: dict[str, Any]) -> dict[str, Any]:
    raw_path = Path(item["path"])
    full = raw_path if raw_path.is_absolute() else Path(data_root) / raw_path
    if not full.exists():
        raise ContractError(f"manifest artifact does not exist: {full}")
    try:
        rel = full.relative_to(data_root).as_posix()
    except ValueError:
        rel = full.as_posix()
    out = {"path": rel}
    if "rows" in item:
        out["rows"] = int(item["rows"])
    if full.is_file():
        out["bytes"] = full.stat().st_size
        out["sha256"] = item.get("sha256") or sha256_file(full)
    else:
        out["dir"] = True
        if "sha256" in item:
            out["sha256"] = item["sha256"]
    return out


def write_manifest(
    data_root: Path,
    *,
    dataset: str,
    layer: str,
    asof: str,
    source: str,
    artifacts: list[dict[str, Any]],
    checks: dict[str, bool],
    schema_version: int = SCHEMA_VERSION,
    meta: dict[str, Any] | None = None,
) -> Path:
    """Validate all DQ checks, hash file artifacts, and atomically write the `_ready` manifest.

    Fails closed: if any check is False or an artifact is missing, no manifest is written.
    """
    if layer not in LAYERS:
        raise ValueError(f"layer must be one of {LAYERS}, got {layer!r}")
    if not checks:
        raise ContractError(f"{dataset} ({asof}): at least one DQ check is required")
    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        raise ContractError(f"{dataset} ({asof}) failed DQ checks: {', '.join(failed)}")
    if not artifacts:
        raise ContractError(f"{dataset} ({asof}): at least one artifact is required")
    root = Path(data_root)
    payload = {
        "dataset": dataset,
        "layer": layer,
        "asof": asof,
        "source": source,
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "schema_version": int(schema_version),
        "artifacts": [_artifact_entry(root, a) for a in artifacts],
        "checks": {k: bool(v) for k, v in checks.items()},
    }
    if meta:
        payload["meta"] = meta
    dest = manifest_path(root, dataset, asof)
    _atomic_write_json(dest, payload)
    return dest


def read_manifest(data_root: Path, dataset: str, asof: str) -> dict[str, Any] | None:
    p = manifest_path(data_root, dataset, asof)
    if not p.is_file():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def require_ready(
    data_root: Path,
    dataset: str,
    asof: str,
    *,
    min_schema_version: int = 1,
    verify_hashes: bool = False,
) -> dict[str, Any]:
    """Fail fast unless `dataset` has a passing `_ready` manifest for `asof` and its artifacts exist."""
    root = Path(data_root)
    data = read_manifest(root, dataset, asof)
    if data is None:
        raise ContractError(f"upstream dataset {dataset!r} is not ready for {asof} (missing {manifest_path(root, dataset, asof)})")
    if data.get("asof") != asof or data.get("dataset") != dataset:
        raise ContractError(f"manifest mismatch for {dataset!r} {asof}: got {data.get('dataset')!r} {data.get('asof')!r}")
    if int(data.get("schema_version") or 0) < min_schema_version:
        raise ContractError(f"{dataset!r} ({asof}) schema_version {data.get('schema_version')} < {min_schema_version}")
    failed = [k for k, v in (data.get("checks") or {}).items() if not v]
    if not data.get("checks") or failed:
        raise ContractError(f"{dataset!r} ({asof}) has failed/empty checks: {failed}")
    for art in data.get("artifacts") or []:
        p = Path(art["path"])
        full = p if p.is_absolute() else root / p
        if not full.exists():
            raise ContractError(f"{dataset!r} ({asof}) artifact missing: {full}")
        if verify_hashes and full.is_file() and art.get("sha256"):
            got = sha256_file(full)
            if got != art["sha256"]:
                raise ContractError(f"{dataset!r} ({asof}) checksum mismatch on {full}: {got} != {art['sha256']}")
    return data
