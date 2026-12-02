# Databricks-compatible compute (extension `databricks`)

Write Spark SQL, PySpark, Structured Streaming and dbt models here and run them on Databricks without changing them.
This extension adds the three things a Databricks workspace has that this stack did not:

| Databricks | Here | Version |
| --- | --- | --- |
| Databricks Runtime 18 LTS (Apache Spark) | `spark-connect`: Spark with Delta Lake, Spark Connect on `sc://localhost:15002`, Spark UI | Spark 4.1.4, Delta 4.3.1 |
| Unity Catalog (`catalog.schema.table`) | `unitycatalog`: Unity Catalog OSS, catalog `workspace` with schema `default` | 0.7.0 |
| Delta tables | managed and external Delta tables on the `uc_data` volume | Delta 4.3.1 |
| Cloud object storage (`s3://`) | MinIO over `s3a://`, already in the stack | |
| Kafka sources | Redpanda, already in the stack, through the Spark Kafka source | |

Spark 4.1 is what Databricks Runtime 18 LTS runs, so SQL dialect, DataFrame API, Delta behaviour and Structured
Streaming semantics match. The catalog is named `workspace` because that is the catalog the Databricks overlays of the
FLUID data products use: `workspace.<schema>.<table>` means the same thing here and there.

## Use it

```yaml
# pattern.yaml
extensions: [databricks]
```

```bash
./lakehouse up
./lakehouse databricks-check        # nine checks, about a minute
```

Connect from Python on your machine (`pip install "pyspark[connect]==4.1.4"`) or from any Spark Connect client:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.demo")
spark.range(10).write.format("delta").saveAsTable("workspace.demo.numbers")
spark.table("workspace.demo.numbers").show()
```

Spark Connect is the protocol behind Databricks Connect, so the DataFrame and SQL code you write against it is the code
you run against a workspace; only the connection and its authentication change. The Spark UI is on `http://localhost:8285`, the Unity Catalog REST API on
`http://localhost:8086/api/2.1/unity-catalog`. Both are linked from the portal.

## What `databricks-check` proves

Run against the live stack on 2 December 2026, 9 of 9:

1. Unity Catalog serves the `workspace` catalog.
2. The session is Spark 4.1 over Spark Connect.
3. Three-part names create a schema and a managed Delta table (`saveAsTable`, no location, as on Databricks).
4. `UPDATE`, `DELETE` and `MERGE INTO`.
5. Time travel (`VERSION AS OF`) and `DESCRIBE HISTORY`.
6. Parquet written to MinIO over `s3a://`, then loaded into Delta with `CREATE TABLE ... AS SELECT`.
7. Structured Streaming from Kafka into Delta with `availableNow`, restarted on the same checkpoint: no replay, no loss.
8. An independent engine (delta-rs) reads an external Delta table Spark wrote and gets the same rows and the same sum.
9. Clean up.

## What is different from Databricks

Say these out loud before relying on the extension.

- **Not Photon.** Same results, different speed. Performance tuning does not carry over.
- **Unity Catalog here has no governance.** Authorization is off, there are no grants, no lineage, no audit log, and any
  caller who reaches port 8086 is an administrator. The port is bound to `127.0.0.1`. Treat Unity Catalog as a naming and
  metadata layer, not as a security boundary.
- **Tables live on a Docker volume, not in MinIO.** Unity Catalog 0.7.0 vends storage credentials only through AWS STS,
  which MinIO does not offer; it also rejects `s3a://` locations. So managed tables are under
  `file:///var/lib/unitycatalog/data` (the `uc_data` volume). Parquet landed in MinIO can be read and loaded, as step 6 shows.
- **Managed tables are catalog-managed.** Unity Catalog coordinates their commits, so a reader that does not talk to the
  catalog cannot open them (delta-rs fails with "Max catalog version is required"). That is true on Databricks too. Use an
  external table (`LOCATION '...'`) when an independent engine must read the files, as step 8 does.
- **Spark Declarative Pipelines (`spark-pipelines`) is installed but does not work against this catalog.** I tried it:
  a materialized view needs `format="delta"`, and then materialization fails creating the Delta log
  (`DELTA_CANNOT_CREATE_LOG_PATH`) and reading a Unity Catalog table inside a pipeline fails to resolve it
  (`DELTA_TABLE_NOT_FOUND` on `default.<table>`). Plain Spark SQL and DataFrame code is unaffected. Delta Live Tables
  / Lakeflow code is therefore not portable *to* this stack, only *from* it.
- **Not available:** Auto Loader (`cloudFiles`), `dbutils`, Databricks SQL warehouses, Workflows, Unity Catalog volumes,
  Photon, serverless compute. Replace Auto Loader with the Kafka source or a plain `readStream` on files; Airflow here and
  Workflows there both call the same notebooks or scripts.
- **`USE CATALOG x` is Databricks SQL, not Spark.** Open-source Spark spells it `SET CATALOG x`. Use fully qualified
  three-part names and the difference never matters.
- **One catalog.** Spark needs each catalog registered in `spark/conf/spark-defaults.conf`
  (`spark.sql.catalog.<name>`), unlike Databricks, which discovers them. `workspace` is registered; add others there and
  in `unitycatalog/bootstrap.sh`.

## Memory

`spark-connect` is limited to 3 GB (about 2.1 GB used after the check) and `unitycatalog` to 768 MB (about 360 MB used).
Raise `SPARK_CONNECT_MEMORY_LIMIT` and `SPARK_DRIVER_MEMORY` in `.env` for larger data. Spark runs in `local[2]` mode:
one JVM, two cores. It is a place to run the code, not a cluster.

## How the images are built

Neither image is pulled ready-made.

- `aquifer-spark` starts from the official `apache/spark:4.1.4-scala2.13-java17-python3-ubuntu` and adds the jars
  Databricks Runtime ships and that image lacks: Delta, the Unity Catalog connector, S3A, and the Kafka source.
- `aquifer-unitycatalog` is built from Unity Catalog's own Maven Central artefacts on a plain Java 17 JRE (759 MB). The
  upstream image is 6 GB because it carries an sbt build cache and compiles at start-up.
- `spark/jars.lock` and `unitycatalog/jars.lock` pin every jar by SHA-256; the Dockerfiles refuse a download that differs.
  `databricks/lock_jars.py` rewrites a lock when you bump a version: put the Maven paths in a file and run
  `python3 databricks/lock_jars.py paths.txt spark/jars.lock`. The Python packages of the Spark image are pinned in
  `spark/requirements.txt`.
- Do not mix two releases of one library in the Spark image: two copies of the Unity Catalog client made the connector
  fail with `NoSuchFieldError`. `tests/test_databricks.py` guards against it.

Bumping to a new Databricks Runtime means: the new Spark tag in `spark/Dockerfile`, then the matching Delta and
Unity Catalog connector jars (`delta-spark_4.1_2.13`, `unitycatalog-spark_4.1_2.13` carry the Spark minor version in
their name), then `./lakehouse lock-write` and `./lakehouse databricks-check`.

## Compose or Helm

This stack is Docker Compose on purpose. It is a single-host development and rehearsal environment: one command brings it
up, one folder holds all of it, and every service is a container with a memory limit on `127.0.0.1`. A Helm chart would
buy a Kubernetes dependency, a second configuration language and slower start-up without changing what the code does.
Move a service to Kubernetes when it needs something Compose cannot give: more than one node, persistent volumes that
outlive the host, real RBAC and network policy, or autoscaling. The Databricks target itself needs no Helm: Databricks is
the managed platform, and what you deploy to it is the contract, the code and a bundle, not containers.
