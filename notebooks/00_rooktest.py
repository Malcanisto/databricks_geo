# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Rooktest: wat kan deze workspace?
# MAGIC
# MAGIC De documentatie van Databricks Free Edition laat een paar dingen open die voor dit project
# MAGIC belangrijk zijn. Dit notebook test ze, zodat de volgende lagen op feiten bouwen.
# MAGIC
# MAGIC | # | Vraag | Waarom het ertoe doet |
# MAGIC |---|---|---|
# MAGIC | 1 | Welke runtime/omgeving draait er? | `ST_*`-functies vereisen runtime 17.1+ |
# MAGIC | 2 | Is het volume bereikbaar? | Daar staan de ruwe bestanden |
# MAGIC | 3 | Werken de `ST_*`-functies? | Kern van de ruimtelijke bewerkingen |
# MAGIC | 4 | Kent `ST_Transform` EPSG:28992 (RD New)? | Onze data is in RD; H3 vereist WGS84 |
# MAGIC | 5 | Kan een `GEOMETRY`-kolom in een Delta-tabel? | Anders bewaren we WKB (binair) |
# MAGIC | 6 | WKB uit Parquet -> GEOMETRY? | Zo komt onze geometrie binnen |
# MAGIC | 7 | Werken H3-functies? | Voor het hexagon-grid in gold |
# MAGIC | 8 | Bestaat er een PySpark-API voor `st_*`? | Of alleen SQL / `expr()` |
# MAGIC | 9 | Is internet (PDOK, PyPI) bereikbaar? | Free Edition beperkt uitgaand verkeer |
# MAGIC
# MAGIC **Draaien:** koppel serverless compute en kies *Run all*. Onderaan staat een samenvatting.
# MAGIC Elke test vangt zijn eigen fout af, dus één mislukte test stopt de rest niet.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters (widgets)
# MAGIC Widgets zijn de notebook-parameters van Databricks. Een job kan ze later overschrijven.
# MAGIC *Vergelijk:* `argparse` in een Python-script, of `psql -v schema=...`.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "geo_oefen")
dbutils.widgets.text("volume", "raw")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

results = []


def check(nr, vraag, fn):
    """Voer een test uit en leg het resultaat vast, ook als hij faalt."""
    try:
        uitkomst = fn()
        results.append((nr, vraag, "OK", str(uitkomst)[:500]))
        print(f"[OK]   {nr} {vraag}: {uitkomst}")
    except Exception as e:  # noqa: BLE001 - bewust breed: we willen elke fout zien
        msg = f"{type(e).__name__}: {e}".replace("\n", " ")[:500]
        results.append((nr, vraag, "MISLUKT", msg))
        print(f"[FOUT] {nr} {vraag}: {msg}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 · Omgeving
# MAGIC `spark` is de SparkSession die Databricks al voor je klaarzet. Op serverless is dat een
# MAGIC *Spark Connect*-sessie: je Python-code stuurt een queryplan naar de server, die het uitvoert.

# COMMAND ----------

check("1a", "Spark-versie", lambda: spark.version)
check(
    "1b",
    "Huidige catalog/schema",
    lambda: spark.sql("SELECT current_catalog() AS c, current_schema() AS s").first().asDict(),
)
check("1c", "Databricks-versie", lambda: spark.sql("SELECT current_version() AS v").first()["v"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Volume
# MAGIC Een volume is een beheerde map in Unity Catalog. Je bereikt hem via een pad `/Volumes/...`.

# COMMAND ----------

check("2", f"Volume {VOLUME_PATH} leesbaar", lambda: [f.name for f in dbutils.fs.ls(VOLUME_PATH)])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · ST-functies
# MAGIC *PostGIS:* `SELECT ST_AsText(ST_GeomFromText('POINT(1 2)'));` en hier precies hetzelfde.

# COMMAND ----------

check(
    "3",
    "ST_GeomFromText + ST_AsText",
    lambda: spark.sql("SELECT st_astext(st_geomfromtext('POINT(1 2)')) AS wkt").first()["wkt"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · RD New (EPSG:28992) en transformatie naar WGS84
# MAGIC Het punt RD (136900, 455900) ligt ongeveer bij de Dom in Utrecht. Na transformatie
# MAGIC verwachten we iets als `POINT(5.12 52.09)` (lengtegraad eerst).
# MAGIC *PostGIS:* `ST_Transform(ST_SetSRID(geom, 28992), 4326)`.

# COMMAND ----------

check(
    "4a",
    "GEOMETRY met SRID 28992",
    lambda: spark.sql(
        "SELECT st_srid(st_geomfromtext('POINT(136900 455900)', 28992)) AS srid"
    ).first()["srid"],
)
check(
    "4b",
    "ST_Transform 28992 -> 4326",
    lambda: spark.sql(
        "SELECT st_astext(st_transform(st_geomfromtext('POINT(136900 455900)', 28992), 4326)) AS wkt"
    ).first()["wkt"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 · GEOMETRY-kolom in een Delta-tabel
# MAGIC *PostGIS:* `CREATE TABLE t (id int, geom geometry(Polygon, 28992));`
# MAGIC Daarna kijken we met `SHOW TBLPROPERTIES` welke Delta-*table features* er nodig zijn.
# MAGIC De testtabel wordt aan het eind weer verwijderd.

# COMMAND ----------

TEST_TABLE = f"{CATALOG}.{SCHEMA}._rooktest_geom"


def geom_in_delta():
    spark.sql(f"CREATE OR REPLACE TABLE {TEST_TABLE} (id INT, geom GEOMETRY(28992))")
    spark.sql(
        f"INSERT INTO {TEST_TABLE} VALUES "
        "(1, st_geomfromtext('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))', 28992))"
    )
    area = spark.sql(f"SELECT st_area(geom) AS a FROM {TEST_TABLE}").first()["a"]
    props = {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES {TEST_TABLE}").collect()
        if r["key"].startswith("delta.")
    }
    return {"oppervlakte (verwacht 100)": area, "delta-properties": props}


check("5", "GEOMETRY(28992) in Delta", geom_in_delta)
spark.sql(f"DROP TABLE IF EXISTS {TEST_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6 · WKB (binair) -> GEOMETRY
# MAGIC Onze Parquet-bestanden bevatten de geometrie als WKB-bytes. Hier maken we een klein
# MAGIC DataFrame met één WKB-punt en zetten dat om met `st_geomfromwkb`.
# MAGIC *PostGIS:* `ST_GeomFromWKB(wkb, 28992)`.

# COMMAND ----------


def wkb_naar_geometry():
    wkb_punt = bytes.fromhex("0101000000000000000000F03F0000000000000040")  # POINT(1 2)
    df = spark.createDataFrame([(1, wkb_punt)], "id INT, wkb BINARY")
    return df.selectExpr("st_astext(st_geomfromwkb(wkb, 28992)) AS wkt").first()["wkt"]


check("6", "st_geomfromwkb", wkb_naar_geometry)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7 · H3
# MAGIC H3 verdeelt de wereld in zeshoeken. Invoer moet WGS84 (lengte, breedte) zijn.
# MAGIC In PostGIS bestaat dit alleen via de extensie `h3-pg`.

# COMMAND ----------

check(
    "7",
    "h3_longlatash3 (res 9)",
    lambda: spark.sql("SELECT h3_longlatash3(5.1214, 52.0907, 9) AS cel").first()["cel"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8 · PySpark-API voor ruimtelijke functies
# MAGIC Lukt dit, dan kunnen we `dbf.st_area(...)` schrijven in plaats van `F.expr("st_area(...)")`.

# COMMAND ----------


def pyspark_st_api():
    from pyspark.databricks.sql import functions as dbf

    namen = [
        "st_area",
        "st_geomfromwkb",
        "st_transform",
        "st_isvalid",
        "st_makevalid",
        "h3_longlatash3",
    ]
    return {n: hasattr(dbf, n) for n in namen}


check("8", "pyspark.databricks.sql.functions", pyspark_st_api)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9 · Uitgaand internet
# MAGIC Draait in de *driver* (gewoon Python). Lukt PDOK, dan kunnen we later optioneel
# MAGIC rechtstreeks inlezen. Lukt het niet, dan blijft de route: lokaal downloaden en uploaden.

# COMMAND ----------

import requests  # noqa: E402

for nr, url in [
    ("9a", "https://api.pdok.nl/kadaster/bag/ogc/v2?f=json"),
    ("9b", "https://service.pdok.nl/cbs/wijken-en-buurten-2024/atom/index.xml"),
    ("9c", "https://pypi.org/simple/shapely/"),
]:
    check(nr, f"GET {url}", lambda u=url: requests.get(u, timeout=10).status_code)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Samenvatting
# MAGIC `display()` toont een DataFrame als tabel in de notebook. *Vergelijk:* `print(df.to_string())`.

# COMMAND ----------

display(spark.createDataFrame(results, "nr STRING, vraag STRING, status STRING, uitkomst STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10 · (optioneel) Bibliotheek installeren met `%pip`
# MAGIC Let op: `%pip` herstart de Python-sessie, daarna zijn `results` en variabelen weg.
# MAGIC Daarom staat deze test als laatste. Lukt hij niet, dan is PyPI niet bereikbaar;
# MAGIC dat is geen probleem, want de pipeline heeft geen extra bibliotheken nodig.

# COMMAND ----------

# MAGIC %pip install shapely

# COMMAND ----------

import shapely  # noqa: E402

print("shapely", shapely.__version__)
