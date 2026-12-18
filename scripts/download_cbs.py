"""Download CBS Wijk- en Buurtkaart 2024 (PDOK) en zet de lagen om naar Parquet.

Bron: https://service.pdok.nl/cbs/wijken-en-buurten-2024/atom/index.xml
Licentie: CC BY 4.0 (CBS / Kadaster via PDOK)

Wat dit script WEL doet: het formaat omzetten (GeoPackage -> Parquet), omdat Spark Parquet
native leest en GeoPackage (SQLite) niet. De geometrie blijft WKB in RD New (EPSG:28992).
Wat het NIET doet: attributen wijzigen, filteren of opschonen. Dat hoort in silver.

Gebruik:
    .venv/bin/python scripts/download_cbs.py [--force]
"""

from __future__ import annotations

import argparse

import pyarrow.parquet as pq
import pyogrio
from _common import DOWNLOAD_DIR, UPLOAD_DIR, download, file_mtime_utc, sha256, write_manifest

URL = "https://service.pdok.nl/cbs/wijken-en-buurten-2024/atom/downloads/wijkenbuurten_2024.gpkg"
LAYERS = ["gemeenten", "wijken", "buurten"]
EXPECTED_CRS = "EPSG:28992"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="opnieuw downloaden")
    args = parser.parse_args()

    gpkg = download(URL, DOWNLOAD_DIR / "wijkenbuurten_2024.gpkg", force=args.force)
    gpkg_hash = sha256(gpkg)
    downloaded_at = file_mtime_utc(gpkg)

    out_dir = UPLOAD_DIR / "cbs_wijkenbuurten_2024"
    out_dir.mkdir(parents=True, exist_ok=True)
    entries = []

    for layer in LAYERS:
        meta, table = pyogrio.read_arrow(gpkg, layer=layer)
        if meta["crs"] != EXPECTED_CRS:
            raise ValueError(f"Onverwachte CRS voor {layer}: {meta['crs']}")
        out = out_dir / f"{layer}.parquet"
        pq.write_table(table, out, compression="zstd")
        print(f"{layer}: {table.num_rows} rijen, {table.num_columns} kolommen -> {out.name}")
        entries.append(
            {
                "dataset": "cbs_wijkenbuurten_2024",
                "laag": layer,
                "bestand": out.name,
                "bestand_sha256": sha256(out),
                "aantal_rijen": table.num_rows,
                "geometrie_kolom": meta["geometry_name"],
                "geometrie_formaat": "WKB",
                "crs": meta["crs"],
                "bron_url": URL,
                "bron_bestand_sha256": gpkg_hash,
                "licentie": "CC BY 4.0",
                "gedownload_op": downloaded_at,
            }
        )

    write_manifest(entries, out_dir / "_manifest.jsonl")


if __name__ == "__main__":
    main()
