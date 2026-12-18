# Geodata-medaillonpipeline in Databricks (oefenproject)

> Werk in uitvoering. Deze README groeit mee per laag; de volledige versie (architectuur,
> lessen, wat Spark hier níet nodig had) volgt na de gold-laag.

Leerproject om hands-on ervaring op te doen met Databricks, PySpark en Delta Lake op publieke
Nederlandse geodata: CBS Wijk- en Buurtkaart 2024 en BAG-panden (gemeente Utrecht) via PDOK.

## Data en licenties

| Dataset | Bron | Licentie |
|---|---|---|
| CBS Wijk- en Buurtkaart 2024 | [PDOK ATOM](https://service.pdok.nl/cbs/wijken-en-buurten-2024/atom/index.xml) | CC BY 4.0 |
| BAG panden | [PDOK OGC API](https://api.pdok.nl/kadaster/bag/ogc/v2) | Public Domain Mark 1.0 |

## Waarom lokaal downloaden?

Databricks Free Edition beperkt uitgaand internetverkeer tot een niet-gepubliceerde lijst
'trusted domains'. Daarom: lokaal downloaden, omzetten naar Parquet (geometrie als WKB, RD New
EPSG:28992), uploaden naar een Unity Catalog-volume. Het manifest (`_manifest.jsonl`) legt per
bestand bron-URL, downloadmoment en SHA-256 vast.

## Draaien

### 1. Lokaal: data ophalen

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python scripts/download_cbs.py      # ~205 MB download, maakt 3 Parquet-bestanden
.venv/bin/python scripts/download_bag.py      # BAG-panden in de bbox van Utrecht (GM0344)
```

Resultaat in `data/upload/`:

```
data/upload/
├── cbs_wijkenbuurten_2024/{gemeenten,wijken,buurten}.parquet + _manifest.jsonl
└── bag_pand_utrecht/pand.parquet + _manifest.jsonl
```

### 2. Databricks

1. Catalog `workspace` → schema `geo_oefen` → volume `raw`.
2. Upload beide mappen uit `data/upload/` naar `/Volumes/workspace/geo_oefen/raw/`
   (mapnamen gelijk houden).
3. Importeer `notebooks/` (Git folder of *Import*), draai `00_rooktest`.

## Structuur

```
scripts/     lokale downloadscripts (geen Spark)
notebooks/   Databricks-notebooks in bronformaat (.py)
```
