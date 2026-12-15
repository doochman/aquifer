"""Acceptance check for the Databricks-compatible compute (extension `databricks`).

Runs inside the spark-connect container (`./lakehouse databricks-check`) and drives the stack the way a Databricks
job would: Spark SQL and DataFrame code over Spark Connect, three-part Unity Catalog names, Delta tables, object
storage and Kafka. Every step prints one line; the exit status is non-zero if any step failed.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
import uuid

UC = os.environ.get("UC_URL", "http://unitycatalog:8080") + "/api/2.1/unity-catalog"
CONNECT = os.environ.get("SPARK_REMOTE", "sc://localhost:15002")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
BUCKET = os.environ.get("CHECK_BUCKET", "warehouse")
CATALOG, SCHEMA = "workspace", "aquifer_check"
RUN = uuid.uuid4().hex[:8]

results: list = []


def step(name: str):
    def wrap(function):
        started = time.time()
        try:
            detail = function()
            results.append((name, True))
            print(f"  ok    {name}" + (f" ({detail})" if detail else "") + f"  [{time.time() - started:.1f}s]", flush=True)
        except Exception as error:  # a failed step must not hide the ones after it
            results.append((name, False))
            print(f"  FAIL  {name}: {str(error).splitlines()[0][:240] if str(error) else type(error).__name__}", flush=True)
        return function
    return wrap


def uc_get(path: str) -> dict:
    with urllib.request.urlopen(f"{UC}{path}", timeout=20) as response:  # noqa: S310 - fixed internal URL
        return json.load(response)


print(f"Databricks-compatible compute check (run {RUN})", flush=True)
from pyspark.sql import SparkSession, functions as F  # noqa: E402

spark = SparkSession.builder.remote(CONNECT).getOrCreate()
table = f"{CATALOG}.{SCHEMA}.orders_{RUN}"
stream_table = f"{CATALOG}.{SCHEMA}.events_{RUN}"
external = f"{CATALOG}.{SCHEMA}.external_{RUN}"
external_path = f"file:///var/lib/unitycatalog/data/external/{RUN}"
parquet = f"s3a://{BUCKET}/aquifer-check/{RUN}/orders"


@step("Unity Catalog serves the workspace catalog")
def _catalog():
    names = [c["name"] for c in uc_get("/catalogs")["catalogs"]]
    assert CATALOG in names, f"{CATALOG} not in {names}"
    uc_get(f"/schemas/{CATALOG}.default")


@step("Spark 4.1 over Spark Connect")
def _version():
    version = spark.version
    assert version.startswith("4.1"), version
    return version


@step("three-part names create a schema and a managed Delta table")
def _create():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    frame = spark.range(1, 101).select(F.col("id").alias("order_id"), (F.col("id") % 5).alias("customer"), (F.col("id") * 1.5).alias("amount"))
    frame.write.format("delta").mode("overwrite").saveAsTable(table)
    assert spark.table(table).count() == 100


@step("MERGE, UPDATE and DELETE")
def _dml():
    spark.sql(f"UPDATE {table} SET amount = amount + 1 WHERE order_id <= 10")
    spark.sql(f"DELETE FROM {table} WHERE order_id > 95")
    spark.sql(f"""MERGE INTO {table} t USING (SELECT 1000 AS order_id, 0 AS customer, 9.5 AS amount UNION ALL SELECT 1 AS order_id, 9 AS customer, 1.0 AS amount) s
                  ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET customer = s.customer WHEN NOT MATCHED THEN INSERT *""")
    assert spark.table(table).count() == 96
    assert spark.sql(f"SELECT customer FROM {table} WHERE order_id = 1").first()[0] == 9


@step("time travel and DESCRIBE HISTORY")
def _history():
    first = spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF 0").first()[0]
    versions = spark.sql(f"DESCRIBE HISTORY {table}").count()
    assert first == 100 and versions >= 4, (first, versions)
    return f"{versions} versions"


@step("object storage: Parquet in MinIO over s3a:// into a Delta table")
def _s3():
    spark.range(1, 51).select(F.col("id").alias("order_id")).write.mode("overwrite").parquet(parquet)
    assert spark.read.parquet(parquet).count() == 50
    spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.landed_{RUN} USING delta AS SELECT * FROM parquet.`{parquet}`")
    assert spark.table(f"{CATALOG}.{SCHEMA}.landed_{RUN}").count() == 50


@step("Structured Streaming: Kafka to Delta, exactly once across a restart")
def _stream():
    topic = f"aquifer.check.{RUN}"
    checkpoint = f"file:///var/lib/unitycatalog/data/checkpoints/{RUN}"

    def publish(first: int, last: int) -> None:
        spark.range(first, last + 1).select(F.col("id").cast("string").alias("key"), F.to_json(F.struct("id")).alias("value")) \
            .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", topic).save()

    def drain() -> None:
        events = spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", topic).option("startingOffsets", "earliest").load() \
            .select(F.col("key").cast("string").alias("event_key"), F.col("timestamp"))
        query = events.writeStream.format("delta").option("checkpointLocation", checkpoint).trigger(availableNow=True).toTable(stream_table)
        query.awaitTermination(120)

    publish(1, 20)
    drain()
    assert spark.table(stream_table).count() == 20
    publish(21, 30)
    drain()  # a new query on the same checkpoint must continue, not replay
    rows = spark.table(stream_table)
    assert rows.count() == 30 and rows.select("event_key").distinct().count() == 30, rows.count()


@step("an independent engine (delta-rs) reads an external Delta table Spark wrote")
def _cross_engine():
    # A managed table is catalog-managed: its commits are coordinated by Unity Catalog, so a reader that does not
    # talk to the catalog cannot open it. An external table is plain Delta in a folder, which is what this proves.
    from deltalake import DeltaTable
    spark.sql(f"CREATE TABLE {external} USING delta LOCATION '{external_path}' AS SELECT * FROM {table}")
    other = DeltaTable(external_path.replace("file://", "")).to_pyarrow_table()
    ours = spark.table(table).agg(F.count("*").alias("n"), F.sum("amount").alias("total")).first()
    assert other.num_rows == ours["n"], (other.num_rows, ours["n"])
    total = sum(other.column("amount").to_pylist())
    assert abs(total - float(ours["total"])) < 1e-6, (total, ours["total"])
    return f"{other.num_rows} rows, same sum"


@step("clean up")
def _cleanup():
    for name in (table, stream_table, external, f"{CATALOG}.{SCHEMA}.landed_{RUN}"):
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA}")


failed = [name for name, ok in results if not ok]
print(f"\n{len(results) - len(failed)} of {len(results)} checks passed" + (f"; failed: {', '.join(failed)}" if failed else ""))
sys.exit(1 if failed else 0)
