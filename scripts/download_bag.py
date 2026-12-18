"""Download BAG-panden voor één gemeente via de PDOK OGC API Features en zet ze om naar Parquet.

Bron: https://api.pdok.nl/kadaster/bag/ogc/v2  (collectie 'pand')
Licentie: Public Domain Mark 1.0

Werkwijze (getest op 2026-12-18):
- De bbox van de gemeente komt uit de CBS-gemeentelaag (draai eerst download_cbs.py).
- We vragen in RD New op: `bbox-crs` en `crs` = EPSG:28992. De API bevestigt dat met de
  response-header `Content-Crs`.
- De API geeft maximaal 1000 features per pagina en pagineert met een `next`-link (cursor).
- Een bbox is een rechthoek: er zitten dus ook panden van buurgemeenten in. Dat is bewust:
  het precieze knippen op de gemeentegrens doen we later in Spark (ruimtelijke join).

Elke pagina wordt ongewijzigd bewaard (data/download/...), daarna gaan alle features in één
Parquet-bestand: properties als kolommen, geometrie als WKB.

Gebruik:
    .venv/bin/python scripts/download_bag.py [--gemeentecode GM0344] [--max-pages N]
"""

from __future__ import annotations

import argparse
import json
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
import shapely
from _common import DOWNLOAD_DIR, UPLOAD_DIR, session, sha256, utc_now, write_manifest

API = "https://api.pdok.nl/kadaster/bag/ogc/v2/collections/pand/items"
RD_NEW = "http://www.opengis.net/def/crs/EPSG/0/28992"
PAGE_LIMIT = 1000  # maximum dat de API teruggeeft (hogere waarden geven ook 1000)
CBS_GPKG = DOWNLOAD_DIR / "wijkenbuurten_2024.gpkg"


def gemeente_bbox(gemeentecode: str) -> tuple[str, tuple[float, float, float, float]]:
    if not CBS_GPKG.exists():
        raise SystemExit("CBS-GeoPackage ontbreekt: draai eerst scripts/download_cbs.py")
    meta, table = pyogrio.read_arrow(
        CBS_GPKG, layer="gemeenten", where=f"gemeentecode = '{gemeentecode}'"
    )
    if table.num_rows != 1:
        raise SystemExit(f"Gemeentecode {gemeentecode} niet (uniek) gevonden")
    geom = shapely.from_wkb(table[meta["geometry_name"]][0].as_py())
    return table["gemeentenaam"][0].as_py(), geom.bounds


def get_with_retry(s, url, params=None, tries=5):
    for attempt in range(1, tries + 1):
        r = s.get(url, params=params, timeout=60)
        if r.status_code in (429, 500, 502, 503, 504) and attempt < tries:
            wait = 2**attempt
            print(f"  HTTP {r.status_code}, opnieuw over {wait}s")
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r
    raise RuntimeError("onbereikbaar")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gemeentecode", default="GM0344", help="CBS-code, standaard Utrecht")
    parser.add_argument("--max-pages", type=int, default=None, help="voor een snelle test")
    args = parser.parse_args()

    naam, bbox = gemeente_bbox(args.gemeentecode)
    slug = naam.lower().replace(" ", "_")
    print(f"Gemeente {naam} ({args.gemeentecode}), bbox RD: {[round(v) for v in bbox]}")

    pages_dir = DOWNLOAD_DIR / f"bag_pand_{slug}" / "pages"
    pages_dir.mkdir(parents=True, exist_ok=True)
    for old in pages_dir.glob("page_*.json"):
        old.unlink()

    s = session()
    url = API
    params = {
        "f": "json",
        "limit": PAGE_LIMIT,
        "bbox": ",".join(f"{v:.3f}" for v in bbox),
        "bbox-crs": RD_NEW,
        "crs": RD_NEW,
    }
    started_at = utc_now()
    features: list[dict] = []
    page = 0
    while url:
        page += 1
        r = get_with_retry(s, url, params)
        if RD_NEW not in r.headers.get("Content-Crs", ""):
            raise RuntimeError(f"Onverwachte Content-Crs: {r.headers.get('Content-Crs')}")
        (pages_dir / f"page_{page:05d}.json").write_text(r.text, encoding="utf-8")
        body = r.json()
        features.extend(body["features"])
        print(f"  pagina {page}: {body['numberReturned']} (totaal {len(features)})")
        nxt = [link["href"] for link in body["links"] if link["rel"] == "next"]
        url = nxt[0] if nxt else None
        params = None  # de next-link bevat alle parameters al
        if args.max_pages and page >= args.max_pages:
            print("  --max-pages bereikt, stoppen")
            break
        time.sleep(0.2)  # wees vriendelijk voor de PDOK-servers

    # Properties -> kolommen. Unie van alle sleutels, zodat ontbrekende velden NULL worden.
    keys = sorted({k for f in features for k in f["properties"]})
    rows = [
        {"feature_id": f.get("id"), **{k: f["properties"].get(k) for k in keys}} for f in features
    ]
    table = pa.Table.from_pylist(rows)
    geoms = shapely.from_geojson([json.dumps(f["geometry"]) for f in features])
    table = table.append_column("geometry_wkb", pa.array(shapely.to_wkb(geoms), pa.binary()))

    out_dir = UPLOAD_DIR / f"bag_pand_{slug}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "pand.parquet"
    pq.write_table(table, out, compression="zstd")
    print(f"{table.num_rows} panden, {table.num_columns} kolommen -> {out}")

    write_manifest(
        [
            {
                "dataset": f"bag_pand_{slug}",
                "laag": "pand",
                "bestand": out.name,
                "bestand_sha256": sha256(out),
                "aantal_rijen": table.num_rows,
                "aantal_paginas": page,
                "geometrie_kolom": "geometry_wkb",
                "geometrie_formaat": "WKB",
                "crs": "EPSG:28992",
                "bron_url": API,
                "bron_bbox_rd": list(bbox),
                "gemeentecode": args.gemeentecode,
                "licentie": "Public Domain Mark 1.0",
                "gedownload_op": started_at,
            }
        ],
        out_dir / "_manifest.jsonl",
    )


if __name__ == "__main__":
    main()
