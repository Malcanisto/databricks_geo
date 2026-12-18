"""Gedeelde hulpfuncties voor de lokale downloadscripts.

Deze scripts draaien op je eigen machine, niet in Databricks: Free Edition beperkt
uitgaand internetverkeer tot een lijst 'trusted domains' en het is niet gedocumenteerd
of PDOK daarbij hoort. Daarom: lokaal downloaden -> Parquet -> uploaden naar een volume.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DOWNLOAD_DIR = ROOT / "data" / "download"  # originele bestanden zoals de bron ze levert
UPLOAD_DIR = ROOT / "data" / "upload"  # wat je naar /Volumes/<catalog>/<schema>/raw/ uploadt

USER_AGENT = "databricks-geo-oefenproject/0.1 (leerproject)"


def utc_now() -> str:
    return dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat()


def file_mtime_utc(path: Path) -> str:
    """Tijdstip waarop een bestand is geschreven (= downloadmoment), in UTC."""
    ts = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.UTC)
    return ts.replace(microsecond=0).isoformat()


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def session() -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = USER_AGENT
    return s


def download(url: str, dest: Path, force: bool = False) -> Path:
    """Download een bestand in stukken; sla over als het al bestaat (tenzij force)."""
    if dest.exists() and not force:
        print(f"Bestaat al, overslaan: {dest}")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with session().get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
    tmp.rename(dest)
    print(f"Gedownload: {dest} ({dest.stat().st_size / 1e6:.1f} MB)")
    return dest


def write_manifest(entries: list[dict], path: Path) -> None:
    """Schrijf een manifest als JSON Lines (één object per regel).

    JSON Lines kan Spark direct lezen met spark.read.json(...), zonder multiLine-optie.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    print(f"Manifest geschreven: {path}")
