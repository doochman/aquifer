# Secure profile

The `secure` extension turns AQUIFER's open lab stack into a data plane that can host more than one tenant's data
without trusting the services around it. It exists because ArtisanB, a multi-tenant business platform, needs exactly
that, and it is written so that any product with the same needs can use it.

It does not make AQUIFER production-ready. `PRODUCTION-READINESS.md` still says NO-GO for real customer data, and the list
at the end of this page says which of its reasons remain.

## What it changes

| | Lab (default) | Secure |
|---|---|---|
| Iceberg catalog | `tabulario/iceberg-rest` on a JDBC catalog, no authentication | Lakekeeper v0.14.2, per-table short-lived storage credentials (STS) |
| Trino and storage keys | Trino holds the MinIO root key | Trino holds **no** storage key; the catalog vends a credential scoped to one table |
| Trino access | Anyone, fixed identity | An access-control plugin: every query must carry a signed capability token, bound to the user name |
| What Trino can read on disk | its own config | exactly four files (bundle, bundle key, token public keys, receipts), never the secrets directory |
| MinIO | S3 API and console published on host ports | no host port at all; reachable only inside the compose network |
| Airflow | holds the MinIO root key | holds no storage key |
| DuckDB, the demo dbt models, Superset seeding, the Flink demo, notebooks | work against the open catalog | switched off or refused until they carry a named principal |

Anything that used to reach Trino or the catalog without a principal is refused here, on purpose. They come back as
named principals with scoped credentials, not by relaxing the profile.

## Enable it

1. Provide a **policy pack**: a Trino access-control plugin directory, its `access-control.properties`, and a run directory
   containing the signed bundle and verification keys. ArtisanB's pack is built by its `policyc` compiler and
   `engine/gateway/enginepack.py`.
2. Point three variables in `.env` at it (paths are relative to this folder):

   ```
   SECURE_ACCESS_CONTROL=../../artisanb-platform/deploy/infra/trino/access-control.properties
   SECURE_PLUGIN_DIR=../../artisanb-platform/deploy/infra/trino/plugin/artisanb-pfse
   SECURE_RUN_DIR=../../artisanb-platform/deploy/infra/run/engine
   ```

3. Enable the extension and leave the unauthenticated profiles off:

   ```
   LAKEHOUSE_EXTENSIONS=secure
   COMPOSE_PROFILES=
   ```

4. `./lakehouse doctor` checks the pack exists, then `./lakehouse up`. The one-shot `lakekeeper-init` creates the bucket
   and a warehouse (`lkwh`) with credential vending enabled.

`./lakehouse lint` validates the secure combination with the others.

### Broker capacity

The secure override sets Redpanda's open-file limits to **8192 soft / 524288 hard**.
The former 1024 soft limit prevented new tenant topics after the local estate grew;
Kafka returned topic error 37 (`Can not increase partition count due to FD limit`).
These limits persist across container recreation. Check the effective limits with
`docker exec aquifer-redpanda-1 cat /proc/1/limits`; topic-creation clients must check
the broker's per-topic response, not treat a completed request as success.
The growing local tenant/topic estate also reached the broker's partition-memory
admission limit with its old 1 GiB process budget, even while actual resident
memory was lower. The approved secure profile now uses **2 GiB** (`--memory=2G`)
inside a **3 GiB** container limit. It preserves the same single development
shard, addresses and data volume; no topics are deleted and no partition-memory
safety checks are disabled. Recreate only the broker to apply it and verify
`rpk cluster health`, then a real tenant topic-create/delete lifecycle.
This is local capacity headroom, not a production sizing or authentication change.

## The Data Platform Interface

What a product may depend on. Everything else can change behind it.

| # | Surface | Contract |
|---|---|---|
| 1 | Event backbone | Kafka API (`HOST_KAFKA_PORT`), schema registry. Topic naming is the product's choice. **Not yet authenticated.** |
| 2 | Catalog | Iceberg REST spec on `HOST_LAKEKEEPER_PORT` (default 8185), warehouse `lkwh`. Stay on the spec; Lakekeeper is replaceable. |
| 3 | Query engine | SQL over HTTP on `HOST_TRINO_PORT`. Identity is a capability token sent as the `pfse_token` extra credential; the plugin binds the user name to it. |
| 4 | Object storage | S3 API, inside the compose network only (no console either). Applications never receive a storage key; only the catalog does. |
| 5 | Orchestration | Airflow with a DAG and dbt project mount. Jobs must carry a named principal (not built). |
| 6 | Telemetry | Prometheus metrics (observability profile). |
| 7 | Identity | Not provided yet. The product's gateway mints tokens and the plugin verifies them with public keys. |
| 8 | Receipts | The plugin appends one line per policy decision to `receipts.jsonl` in the run directory. |

## Opening the MinIO console (deliberately, briefly)

The console is the full-privilege path to every tenant's raw files, so it is not published. When an operator needs it:

```sh
docker run --rm -p 127.0.0.1:9004:9001 --network aquifer_default alpine/socat tcp-listen:9001,fork,reuseaddr tcp:minio:9001
```

then open http://127.0.0.1:9004 and stop the command when done. Credentials: `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` in `.env`.

## Verifying a build of this profile

The acceptance test is the consuming product's own suites. For ArtisanB that is the hostile cross-tenant suite
(`tests/hostile-suite`), the storage suite, the row-level-security suite, provisioning and erasure, lake projection and
quote-to-cash, run with `ARTISANB_DATAPLANE=aquifer-secure`. Results are in that repository
(`deploy/dataplane/conformance-aquifer-secure.md`).

## What is not done (honest list)

- **The broker is unauthenticated.** SASL and per-topic ACLs are not configured.
- **The catalog has no authorisation.** OpenFGA behind Lakekeeper is not wired, so a caller that can reach the catalog can
  list namespaces (an existence oracle) and the catalog still holds one long-lived storage key.
- **The bundle is signed with a shared HMAC key** that the plugin also holds, so a compromised engine could forge a policy
  bundle. Asymmetric signing is the fix.
- **No streaming, orchestration or BI principal yet.** Flink, dbt via Airflow, Superset and notebooks cannot reach tenant
  data until each carries a scoped principal.
- Redpanda Console can show message payloads, which carry tenant data. Treat it as operator-only.
- Single host, no TLS, no backups beyond the lab's `backup` command.
