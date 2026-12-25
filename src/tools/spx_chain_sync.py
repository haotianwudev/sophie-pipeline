"""Keep the local unified SPX chain archive in step with the live capture in GCS.

The live ETL writes one full-chain Parquet per session to gs://<bucket>/spx/chain/. Backtests (SOPHIE's
`spx_chain` dataset, sophie-option-research) read the local archive data/spx_chain_unified instead, which
nothing kept current. `sync_live_chain()` closes that gap; it is the design in docs/spx-chain-local-sync.md:

1. list the bucket with MD5s (`gcloud storage ls --json`) and diff against a local manifest
2. download only new or changed days, verify the MD5, move into data/live_daily_gcs (year=/month= layout);
   a past day that changed upstream keeps its old copy in data/spx_chain_sync/superseded/ and is reported
3. reshape each new day to the canonical schema (pure column mapping: Cboe's greeks are never recomputed),
   validate it, and publish it atomically; a day that fails goes to data/spx_chain_sync/quarantine/
4. compare captured days with real SPX sessions (Postgres `prices`) to find capture gaps: sessions the ETL
   never recorded, the only kind that cannot be recovered
5. write data/spx_chain_sync/sync_status.json

Idempotent: safe to run any time, any number of times. Its bookkeeping lives in data/spx_chain_sync/, never
inside the archive: SOPHIE reads every *.parquet under the archive and fingerprints every file in it, so a
status file there would change the fingerprint (and invalidate cached runs) on every sync.

Used by `spx-option-snapshot/sync_live_chain.py` (CLI) and the `spx_chain_sync` tool of the Sophie data
plugin for SOPHIE (sophie_agent/deep/plugin.py).
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Optional

import pandas as pd

from src.tools.spx_chain_schema import CANONICAL_COLUMNS, SOURCE_CBOE_LIVE, write_canonical_chain

ROOT = Path(__file__).resolve().parents[2]
BUCKET = os.environ.get("SPX_CHAIN_BUCKET", "sophie-option-archive")
PREFIX = "spx/chain"
MIRROR = ROOT / "data" / "live_daily_gcs"
UNIFIED = ROOT / "data" / "spx_chain_unified"
SYNC_DIR = ROOT / "data" / "spx_chain_sync"
MANIFEST = SYNC_DIR / "manifest.json"
STATUS = SYNC_DIR / "sync_status.json"
FIRST_LIVE_DAY = date(2026, 8, 21)
ROOTS = {"SPX", "SPXW"}
THIN_DAY = 0.5  # a day with fewer rows than this share of the recent median is suspicious
MIN_QUOTED = 0.5  # share of contracts with a bid or an ask; ~0.98 on a normal day
# Cboe clears bids and asks after the close: on a 13:00 ET half day (11-27, 12-24) the 17:00 ET capture
# holds IV and volume but no quotes at all, so the day cannot price a fill.
GCLOUD_FALLBACK = r"C:\Program Files (x86)\Google\Cloud SDK\google-cloud-sdk\bin\gcloud.cmd"
AUTH_WORDS = ("auth", "login", "credential", "reauthenticat", "401", "403")


class SyncError(RuntimeError):
    def __init__(self, message: str, auth: bool = False):
        super().__init__(message)
        self.auth = auth


# ---- the bucket ----------------------------------------------------------------------------------

def _gcloud() -> str:
    # on Windows the SDK's bin folder also holds an extensionless shell script named gcloud; only the .cmd runs
    names = ("gcloud.cmd", "gcloud") if os.name == "nt" else ("gcloud",)
    found = next((w for w in map(shutil.which, names) if w), None)
    found = found or (GCLOUD_FALLBACK if Path(GCLOUD_FALLBACK).exists() else None)
    if not found:
        raise SyncError("gcloud CLI not found; install the Google Cloud SDK and run `gcloud auth login`")
    return found


def _run(args: list[str], timeout: int = 300) -> str:
    try:
        p = subprocess.run([_gcloud(), *args], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        raise SyncError(f"gcloud timed out: {' '.join(args)}") from e
    except OSError as e:
        raise SyncError(f"could not run gcloud: {e}") from e
    if p.returncode != 0:
        err = (p.stderr or p.stdout).strip()
        raise SyncError(err[-800:], auth=any(w in err.lower() for w in AUTH_WORDS))
    return p.stdout


def day_of(name: str) -> date:
    """spx_chain_YYYY-MM-DD.parquet -> date (biz_date lives only in the file name)."""
    return date.fromisoformat(Path(name).stem.removeprefix("spx_chain_"))


def list_bucket() -> dict[date, dict]:
    """day -> {name, md5, size, generation} for every session file in the bucket."""
    out = json.loads(_run(["storage", "ls", "--json", f"gs://{BUCKET}/{PREFIX}/**"]) or "[]")
    days = {}
    for obj in out:
        m = obj.get("metadata", {})
        name = m.get("name", "")
        if not name.endswith(".parquet") or "spx_chain_" not in name:
            continue
        days[day_of(name)] = {"name": name, "md5": m["md5Hash"], "size": int(m["size"]),
                              "generation": m.get("generation")}
    return days


def _download(name: str, dest: Path) -> None:
    _run(["storage", "cp", f"gs://{BUCKET}/{name}", str(dest)], timeout=600)


# ---- local files ---------------------------------------------------------------------------------

def md5_b64(path: Path) -> str:
    """The file's MD5 in GCS's encoding (base64 of the digest)."""
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return base64.b64encode(h.digest()).decode()


def mirror_path(d: date) -> Path:
    return MIRROR / f"year={d.year}" / f"month={d.month:02d}" / f"spx_chain_{d.isoformat()}.parquet"


def unified_path(d: date) -> Path:
    return UNIFIED / f"year={d.year}" / f"month={d.month:02d}" / f"day={d.day:02d}" / "chain.parquet"


def unified_source(d: date) -> Optional[str]:
    """The `source` of the day published in the archive, or None when there is none."""
    f = unified_path(d)
    if not f.exists():
        return None
    src = pd.read_parquet(f, columns=["source"])["source"]
    return str(src.iloc[0]) if len(src) else None


def repaired(d: date) -> Optional[str]:
    """The source a day was repaired from (e.g. ThetaData for a day the live capture missed or captured
    after the close), or None. The sync never touches a repaired day."""
    src = unified_source(d)
    return src if src and src != SOURCE_CBOE_LIVE else None


def _read_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def _write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, path)


# ---- reshape and validate ------------------------------------------------------------------------

def to_canonical(df: pd.DataFrame, biz_date: date, spot: Optional[float] = None) -> pd.DataFrame:
    """A live Cboe chain file -> the canonical unified schema. Pure column mapping.

    underlying_price comes from the file (the ETL stores it from 2026-12-24) or else `spot`, the level the
    ETL captured with the chain (spx_option_snapshot.spot)."""
    expiration = pd.to_datetime(df["expiration"]).dt.date
    out = pd.DataFrame({c: df[c] if c in df.columns else None for c in CANONICAL_COLUMNS})
    if "underlying_price" not in df.columns or df["underlying_price"].isna().all():
        out["underlying_price"] = spot
    out["biz_date"] = biz_date
    out["dte"] = expiration.map(lambda e: (e - biz_date).days)
    out["source"] = SOURCE_CBOE_LIVE
    return out[CANONICAL_COLUMNS]


def validate_day(df: pd.DataFrame, biz_date: date, recent_rows: Iterable[int] = ()) -> list[str]:
    """Problems that keep a day out of the archive (empty list: publish it)."""
    problems = []
    missing = [c for c in CANONICAL_COLUMNS if c not in df.columns]
    if missing:
        problems.append(f"missing columns {missing}")
        return problems
    if df.empty:
        return ["no rows"]
    if (df["biz_date"] != biz_date).any():
        problems.append("biz_date differs from the file's date")
    if (df["dte"] < 0).any():
        problems.append(f"{int((df['dte'] < 0).sum())} contracts expired before biz_date")
    roots = set(df["root"].dropna().unique())
    if not roots or roots - ROOTS:
        problems.append(f"unexpected roots {sorted(roots - ROOTS) or 'none'}")
    quoted = float(((df["bid"].fillna(0) > 0) | (df["ask"].fillna(0) > 0)).mean())
    if quoted < MIN_QUOTED:
        problems.append(f"no live quotes: {quoted:.0%} of contracts have a bid or ask (captured after the close?)")
    dup = df.duplicated(["root", "expiration", "strike", "type"]).sum()
    if dup:
        problems.append(f"{int(dup)} duplicate contracts")
    recent = sorted(recent_rows)
    if len(recent) >= 5:
        median = recent[len(recent) // 2]
        if len(df) < THIN_DAY * median:
            problems.append(f"thin day: {len(df)} rows vs recent median {median}")
    return problems


# ---- calendar ------------------------------------------------------------------------------------

def spx_sessions(start: date, end: date) -> list[date]:
    """Real SPX sessions from Postgres `prices` (kept current by the daily price ETL)."""
    from src.tools.api_db import get_db_connection

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT biz_date FROM prices WHERE ticker = 'SPX' AND biz_date BETWEEN %s AND %s",
                        (start, end))
            return sorted(r[0] for r in cur.fetchall())
    finally:
        conn.close()


def snapshot_spots() -> dict[date, float]:
    """Cboe's spot at each capture, as the live ETL stored it (Postgres spx_option_snapshot.spot)."""
    from src.tools.api_db import get_db_connection

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT biz_date, spot FROM spx_option_snapshot WHERE spot IS NOT NULL")
            return {r[0]: float(r[1]) for r in cur.fetchall()}
    finally:
        conn.close()


# ---- the sync ------------------------------------------------------------------------------------

def sync_live_chain(dry_run: bool = False, republish: bool = False,
                    sessions: Optional[Callable[[date, date], list[date]]] = None) -> dict:
    """Pull new live chain days from GCS and publish them into the unified archive.

    dry_run: report what would change, write nothing. republish: re-reshape every mirrored day (after a
    schema change), not only new or changed ones. sessions: the trading calendar (default: Postgres SPX
    prices). Returns the status dict also written to sync_status.json; status["ok"] is False on an auth
    failure, quarantined days or capture gaps.
    """
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    status: dict = {"synced_at": started, "dry_run": dry_run, "ok": False, "auth_ok": True, "error": None,
                    "bucket_latest": None, "local_latest": None, "pulled": [], "changed": [],
                    "published": [], "quarantined": {}, "repaired": {}, "capture_gaps": None, "notes": []}
    try:
        bucket = list_bucket()
    except SyncError as e:
        status.update(auth_ok=not e.auth, error=str(e))
        if not dry_run:
            _write_json(STATUS, status)
        return status

    manifest: dict = _read_json(MANIFEST, {})
    status["bucket_latest"] = max(bucket).isoformat() if bucket else None

    # adopt files pulled before the manifest existed when their MD5 matches the bucket
    for d, obj in bucket.items():
        key, local = d.isoformat(), mirror_path(d)
        if key not in manifest and local.exists() and md5_b64(local) == obj["md5"]:
            manifest[key] = {"md5": obj["md5"], "size": obj["size"], "pulled_at": None}

    to_publish: list[date] = []
    for d in sorted(bucket):
        obj, key, local = bucket[d], d.isoformat(), mirror_path(d)
        entry = manifest.get(key)
        if entry and entry["md5"] == obj["md5"] and local.exists():
            if republish or entry.get("published") != obj["md5"] or not unified_path(d).exists():
                to_publish.append(d)
            continue
        changed = entry is not None and local.exists()
        status["changed" if changed else "pulled"].append(key)
        to_publish.append(d)
        if dry_run:
            continue
        local.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=local.parent) as tmpdir:
            tmp = Path(tmpdir) / local.name
            _download(obj["name"], tmp)
            if md5_b64(tmp) != obj["md5"]:
                raise SyncError(f"MD5 mismatch after download: {obj['name']}")
            if changed:  # versioning is off upstream: the local copy is the only record of the old capture
                keep = SYNC_DIR / "superseded" / f"{local.stem}.{entry['md5'][:8].replace('/', '_')}.parquet"
                keep.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(local, keep)
            os.replace(tmp, local)
        manifest[key] = {"md5": obj["md5"], "size": obj["size"],
                         "pulled_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}

    for d in list(to_publish):
        src = repaired(d)
        if src:
            status["repaired"][d.isoformat()] = src
            to_publish.remove(d)

    if dry_run:
        status["published"] = [d.isoformat() for d in to_publish]
        status["notes"].append("dry run: nothing written")
    else:
        spots: dict = {}
        if to_publish:
            try:
                spots = snapshot_spots()
            except Exception as e:  # files from 2026-12-24 on carry their own spot
                status["notes"].append(f"spot lookup failed, older days published without underlying_price: {e}")
        for d in to_publish:
            key = d.isoformat()
            recent = [v["rows"] for k, v in sorted(manifest.items()) if k < key and v.get("rows")][-20:]
            df = to_canonical(pd.read_parquet(mirror_path(d)), d, spots.get(d))
            problems = validate_day(df, d, recent)
            if problems:
                status["quarantined"][key] = problems
                q = SYNC_DIR / "quarantine" / f"{key}.parquet"
                q.parent.mkdir(parents=True, exist_ok=True)
                df.to_parquet(q, index=False)
                if unified_path(d).exists():  # published by an earlier, laxer check: take it back out
                    unified_path(d).unlink()
                    unified_path(d).parent.rmdir()
                manifest[key].pop("published", None)
                continue
            write_canonical_chain(d, df.to_dict(orient="records"), UNIFIED)
            manifest[key].update(published=manifest[key]["md5"], rows=len(df),
                                 expirations=int(df["expiration"].nunique()))
            status["published"].append(key)
        _write_json(MANIFEST, manifest)

    published = [date.fromisoformat(k) for k, v in manifest.items() if v.get("published")]
    published += [date.fromisoformat(k) for k in status["repaired"]]
    status["local_latest"] = max(published).isoformat() if published else None

    if bucket:
        try:
            cal = (sessions or spx_sessions)(FIRST_LIVE_DAY, max(bucket))
            missing = [s for s in cal if s not in bucket]
            for s in missing:
                src = repaired(s)
                if src:
                    status["repaired"][s.isoformat()] = src
            status["capture_gaps"] = [s.isoformat() for s in missing if not repaired(s)]
        except Exception as e:  # the calendar is a check, not a reason to fail the sync
            status["notes"].append(f"capture-gap check skipped: {e}")

    status["ok"] = (not status["quarantined"]) and not status["capture_gaps"]
    status["summary"] = summary_line(status)
    if not dry_run:
        _write_json(STATUS, status)
    return status


def summary_line(s: dict) -> str:
    """One line for readers of sync_status.json (SOPHIE's dataset status convention: ok, summary, synced_at)."""
    if s.get("error"):
        return f"sync failed: {s['error'][:200]}"
    parts = [f"local archive newest {s.get('local_latest')}, bucket newest {s.get('bucket_latest')}"]
    if s.get("capture_gaps"):
        parts.append(f"sessions never captured: {', '.join(s['capture_gaps'])}")
    if s.get("quarantined"):
        parts.append(f"quarantined: {', '.join(s['quarantined'])}")
    if s.get("repaired"):
        parts.append(f"repaired from another source: {', '.join(sorted(s['repaired']))}")
    return "; ".join(parts)


def last_status() -> dict:
    """The status written by the last sync (empty when it never ran)."""
    return _read_json(STATUS, {})


def format_status(s: dict) -> str:
    """A few lines for a person or a model."""
    if not s:
        return "The SPX chain sync has never run."
    if not s.get("auth_ok", True):
        return f"Sync failed: gcloud is not signed in. Run `gcloud auth login`, then sync again.\n{s.get('error')}"
    if s.get("error"):
        return f"Sync failed: {s['error']}"
    lines = [f"SPX chain sync {'(dry run) ' if s.get('dry_run') else ''}at {s['synced_at']}: "
             f"{'OK' if s['ok'] else 'NEEDS ATTENTION'}",
             f"bucket newest {s['bucket_latest']}, local archive newest {s['local_latest']}",
             f"pulled {len(s['pulled'])}, changed upstream {len(s['changed'])}, published {len(s['published'])}"]
    if s["published"]:
        lines.append(f"published: {s['published'][0]} .. {s['published'][-1]}")
    if s["changed"]:
        lines.append(f"CHANGED UPSTREAM (old copies in data/spx_chain_sync/superseded): {s['changed']}")
    if s.get("repaired"):
        lines.append("repaired from another source: " + ", ".join(f"{d} ({src})" for d, src in sorted(s["repaired"].items())))
    for day, why in s["quarantined"].items():
        lines.append(f"QUARANTINED {day}: {'; '.join(why)}")
    if s["capture_gaps"]:
        lines.append(f"CAPTURE GAPS (sessions never recorded, unrecoverable from this feed): {s['capture_gaps']}")
    lines += s.get("notes", [])
    return "\n".join(lines)
