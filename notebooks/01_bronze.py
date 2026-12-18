# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ruwe data als Delta-tabellen
# MAGIC
# MAGIC **Doel:** de Parquet-bestanden uit het volume ongewijzigd vastleggen als Delta-tabellen,
# MAGIC aangevuld met herkomst-metadata. Geen opschoning: dat is silver.
# MAGIC
# MAGIC | Bron (volume) | Bronze-tabel |
# MAGIC |---|---|
# MAGIC | `cbs_wijkenbuurten_2024/gemeenten.parquet` | `bronze_cbs_gemeenten` |
# MAGIC | `cbs_wijkenbuurten_2024/wijken.parquet` | `bronze_cbs_wijken` |
# MAGIC | `cbs_wijkenbuurten_2024/buurten.parquet` | `bronze_cbs_buurten` |
# MAGIC | `bag_pand_utrecht/pand.parquet` | `bronze_bag_pand` |
# MAGIC
# MAGIC Toegevoegde kolommen (prefix `_` = metadata, geen brondata):
# MAGIC `_bron_bestand`, `_bron_url`, `_bron_sha256`, `_licentie`, `_crs`, `_gedownload_op`,
# MAGIC `_ingeladen_op`, `_run_id`.
# MAGIC
# MAGIC De geometrie blijft hier **WKB (binair)**, precies zoals in het bronbestand.
# MAGIC In silver wordt het een `GEOMETRY(28992)`-kolom.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "geo_oefen")
dbutils.widgets.text("volume", "raw")
dbutils.widgets.dropdown("schrijfmodus", "overwrite", ["overwrite", "append"])
dbutils.widgets.dropdown("demo_delta", "ja", ["ja", "nee"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{dbutils.widgets.get('volume')}"
SCHRIJFMODUS = dbutils.widgets.get("schrijfmodus")
DEMO = dbutils.widgets.get("demo_delta") == "ja"

spark.sql(f"USE {CATALOG}.{SCHEMA}")  # vergelijk: SET search_path TO geo_oefen;

# COMMAND ----------

import uuid

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RUN_ID = str(uuid.uuid4())
print("run_id:", RUN_ID)

BRONNEN = [
    # (map in volume, bestand, doeltabel)
    ("cbs_wijkenbuurten_2024", "gemeenten.parquet", "bronze_cbs_gemeenten"),
    ("cbs_wijkenbuurten_2024", "wijken.parquet", "bronze_cbs_wijken"),
    ("cbs_wijkenbuurten_2024", "buurten.parquet", "bronze_cbs_buurten"),
    ("bag_pand_utrecht", "pand.parquet", "bronze_bag_pand"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stap 1 · Inlezen en metadata toevoegen
# MAGIC
# MAGIC **Lazy evaluation.** `spark.read.parquet(...)` leest nog niets: het bouwt een *plan*.
# MAGIC Pas een *actie* (`count()`, `display()`, `write`) voert het uit. Vergelijk het met een
# MAGIC SQL-view die pas iets doet als je hem selecteert, niet met `pd.read_parquet`, dat direct
# MAGIC alles in het geheugen laadt.
# MAGIC
# MAGIC **`_metadata`-kolom.** Bij bestandsbronnen geeft Databricks een verborgen kolom
# MAGIC `_metadata` met o.a. `file_name` en `file_path`. Daarmee weet elke rij uit welk bestand hij
# MAGIC komt. In PostGIS/ogr2ogr zou je dat zelf als kolom moeten toevoegen.
# MAGIC
# MAGIC **Let op: bestanden die met `_` of `.` beginnen, slaat Spark over.** Die conventie bestaat
# MAGIC voor bestanden als `_SUCCESS` en mappen als `_delta_log`. Een manifest met de naam
# MAGIC `_manifest.jsonl` zou dus onzichtbaar zijn: dat leidt tot `UNABLE_TO_INFER_SCHEMA`.
# MAGIC
# MAGIC **Join met het manifest.** Het manifest (`manifest.jsonl`) is een klein lookup-tabelletje.
# MAGIC `F.broadcast(...)` vertelt Spark het naar elke executor te kopiëren in plaats van beide
# MAGIC kanten te herverdelen (*shuffle*). Vergelijk: een kleine dimensietabel in een hash join.

# COMMAND ----------


def lees_met_metadata(map_naam: str, bestand: str) -> DataFrame:
    pad = f"{VOLUME_PATH}/{map_naam}"
    manifest = (
        spark.read.json(f"{pad}/manifest.jsonl")
        .select(
            F.col("bestand").alias("_m_bestand"),
            F.col("bron_url").alias("_bron_url"),
            F.col("bestand_sha256").alias("_bron_sha256"),
            F.col("licentie").alias("_licentie"),
            F.col("crs").alias("_crs"),
            F.to_timestamp("gedownload_op").alias("_gedownload_op"),
            F.col("aantal_rijen").alias("_m_aantal_rijen"),
        )
        .where(F.col("_m_bestand") == bestand)
    )

    df = (
        spark.read.parquet(f"{pad}/{bestand}")
        .select("*", F.col("_metadata.file_path").alias("_bron_bestand"))
        .withColumn("_m_bestand", F.element_at(F.split("_bron_bestand", "/"), -1))
    )

    return (
        df.join(F.broadcast(manifest), on="_m_bestand", how="left")
        .withColumn("_ingeladen_op", F.current_timestamp())
        .withColumn("_run_id", F.lit(RUN_ID))
        .drop("_m_bestand")
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stap 2 · Schrijven als Delta
# MAGIC
# MAGIC `saveAsTable` maakt een *managed* Delta-tabel in Unity Catalog: Databricks beheert de
# MAGIC bestanden, jij werkt met de tabelnaam. Vergelijk: `CREATE TABLE ... AS SELECT` in PostGIS.
# MAGIC
# MAGIC **overwrite versus append**
# MAGIC - `overwrite` (standaard hier): de tabel is altijd precies de laatste levering. Opnieuw
# MAGIC   draaien geeft hetzelfde resultaat (*idempotent*). De oude versie is niet weg: Delta
# MAGIC   bewaart hem als eerdere versie (*time travel*, zie onderaan).
# MAGIC   Vergelijk: `TRUNCATE` + `INSERT`, maar dan met een terugdraaiknop.
# MAGIC - `append`: elke run voegt rijen toe. Handig als je alle leveringen wilt bewaren, maar dan
# MAGIC   moet silver per `_run_id` de laatste levering kiezen. Twee keer draaien = dubbele rijen.
# MAGIC
# MAGIC `overwriteSchema=true` staat toe dat het schema bij een overwrite verandert (bijvoorbeeld
# MAGIC als CBS een kolom toevoegt). Bij append gebruik je daarvoor `mergeSchema` (zie demo).

# COMMAND ----------

resultaten = []
for map_naam, bestand, tabel in BRONNEN:
    df = lees_met_metadata(map_naam, bestand)
    writer = df.write.format("delta").mode(SCHRIJFMODUS)
    if SCHRIJFMODUS == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(tabel)

    # Afstemming: komt het aantal rijen in de tabel overeen met het manifest?
    # Bij append tellen we alleen de rijen van deze run.
    geschreven = spark.table(tabel).where(F.col("_run_id") == RUN_ID)
    stats = geschreven.agg(
        F.count("*").alias("rijen"),
        F.first("_m_aantal_rijen").alias("manifest"),
        F.count_if(F.col("_bron_url").isNull()).alias("zonder_manifest"),
    ).first()
    resultaten.append((tabel, stats["rijen"], stats["manifest"], stats["zonder_manifest"]))

display(
    spark.createDataFrame(
        resultaten, "tabel STRING, rijen LONG, volgens_manifest LONG, rijen_zonder_manifest LONG"
    ).withColumn("klopt", F.col("rijen") == F.col("volgens_manifest"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC De kolom `_m_aantal_rijen` was alleen nodig voor de afstemming hierboven, maar staat nu in
# MAGIC elke rij. Dat is bewust zichtbaar gelaten: in silver kiezen we expliciet welke kolommen we
# MAGIC meenemen. Bekijk een paar rijen en het schema:

# COMMAND ----------

display(spark.table("bronze_bag_pand").limit(5))

# COMMAND ----------

spark.table("bronze_bag_pand").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Let op de kolom **`verblijfsobject.href`**: er zit een punt in de naam. Spark leest een punt
# MAGIC als "veld in een struct", dus je moet hem met backticks aanspreken:
# MAGIC `F.col("`verblijfsobject.href`")`. In silver hernoemen we hem.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stap 3 · Delta-geschiedenis
# MAGIC Elke schrijfactie is een versie in het transactielog (`_delta_log`). Draai dit notebook
# MAGIC twee keer en je ziet hier twee versies. PostGIS heeft geen equivalent; het dichtst bij
# MAGIC komt een audit-tabel met triggers, of point-in-time recovery van de hele database.

# COMMAND ----------

display(
    spark.sql("DESCRIBE HISTORY bronze_cbs_buurten").select(
        "version", "timestamp", "operation", "operationParameters", "operationMetrics"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demo · schema-evolutie en time travel (los van de pipeline)
# MAGIC Draait alleen als widget `demo_delta` = `ja`. De job zet hem later op `nee`.
# MAGIC Werkt op een eigen tabel `_demo_delta`, die aan het eind wordt verwijderd.
# MAGIC
# MAGIC 1. Versie 0: een tabel met twee kolommen.
# MAGIC 2. Append met een **extra kolom zonder** `mergeSchema` → Delta weigert (*schema enforcement*).
# MAGIC    Vergelijk: PostGIS weigert ook een `INSERT` met een kolom die niet bestaat.
# MAGIC 3. Dezelfde append **met** `mergeSchema` → de kolom wordt toegevoegd (*schema evolution*),
# MAGIC    oude rijen krijgen `NULL`. Vergelijk: `ALTER TABLE ... ADD COLUMN` + `INSERT` in één stap.
# MAGIC 4. Time travel: `VERSION AS OF 0` toont de tabel van vóór de wijziging.

# COMMAND ----------

if DEMO:
    demo = "_demo_delta"
    spark.createDataFrame([("GM0344", "Utrecht")], "code STRING, naam STRING").write.mode(
        "overwrite"
    ).saveAsTable(demo)

    nieuw = spark.createDataFrame(
        [("GM0363", "Amsterdam", 931298)], "code STRING, naam STRING, inwoners INT"
    )
    try:
        nieuw.write.mode("append").saveAsTable(demo)
        print("Onverwacht: append zonder mergeSchema lukte")
    except Exception as e:  # noqa: BLE001
        print("Zoals verwacht geweigerd:", type(e).__name__, str(e).splitlines()[0][:200])

    nieuw.write.mode("append").option("mergeSchema", "true").saveAsTable(demo)

    print("Huidige versie:")
    display(spark.table(demo))
    print("Versie 0 (time travel):")
    display(spark.sql(f"SELECT * FROM {demo} VERSION AS OF 0"))
    display(spark.sql(f"DESCRIBE HISTORY {demo}").select("version", "operation"))

    spark.sql(f"DROP TABLE {demo}")
