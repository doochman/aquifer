# Portal

One served page, `http://localhost:8099/` (`./lakehouse open portal`), that answers three questions: *what is running*, *how do I
sign in*, and *what data products exist and what is in them*. It is a core service (`portal` in `compose.yaml`), a few hundred
lines of Python standard library in `portal/server.py` and one self-contained `portal/index.html` (no CDN, works offline).

```sh
./lakehouse up                                # starts it with everything else
./lakehouse compose up -d --no-deps portal    # or just the portal, on a running stack
./lakehouse open portal
```

## What the page shows

- **Platform components**, grouped Platform (Trino, MinIO, Iceberg catalogue), Orchestration, Analytics, Streaming,
  Observability and Extensions. Each card has a status (text as well as colour), an *Open* button, the user name with *Copy*, and
  the password masked behind *Reveal* (hidden again after 20 seconds) and *Copy* (copies without displaying it). Trino, MinIO and
  Redpanda cards carry a *Connection* disclosure: the host-side strings from `./lakehouse connect`, with secrets left as placeholders.
- **Data products**: one card per table that carries the property `fabric.product`, then the other tables. Click a card for the
  schema with a per-column profile (nulls, distinct values, min and max), sample rows (20, then up to 200), every release fact
  with full digests, and copy-paste queries (Trino SQL, `./lakehouse sql`, Python `trino` client, DuckDB, snapshot history).
- Health summary, last-updated time, refresh every 10 seconds (paused while the tab is hidden), dark and light themes.

## Data products: the table-property convention

A table is a **data product** when its Iceberg table properties include `fabric.product`. Whatever deploys a product writes these
properties (all but `fabric.product` are optional; the portal shows what is there):

| Property | Meaning |
| --- | --- |
| `fabric.product` | Product id, for example `silver.ops.tower_maintenance_tickets` |
| `fabric.lane` | Delivery lane (`dev`, `test`, `prod`, ...), shown as a badge |
| `fabric.version` | Released version; a JSON object such as `{"orders": "1.0.0"}` is shown as `1.0.0` |
| `fabric.bundle_sha256` | Digest of the deployed bundle |
| `fabric.code_digest` | Digest of the code that built the table |
| `fabric.source_commit` | Source commit of the contract |
| `fabric.contract_sha256` | Digest of the contract |
| `fabric.deployed_at` | Deployment time, ISO 8601 |
| `fabric.rows` | Rows the deployment reported; the drawer compares it with the table now |
| `fabric.audit` | Audit summary, for example `8 pass / 2 not checked` |
| `fabric.source` | What deployed it |

The Iceberg `comment` property is the description. Other `fabric.*` keys are listed too. Row count, column count and last
update come from Trino itself (`count(*)`, `information_schema`, the `"<table>$snapshots"` metadata table), so they are always
live. Trino's `extra_properties` rejects dotted keys such as `fabric.product`, so write them through the catalogue instead, for
example with PyIceberg (`with table.transaction() as tx: tx.set_properties({"fabric.product": "gold.sales.revenue"})`).

Tables without `fabric.product` (such as the sample `shop` tables) are listed under *Other tables*.

## Delta tables (Unity Catalog)

With the `databricks` extension the portal also lists the **Delta tables** registered in Unity Catalog, in a panel below the
data products. It reads the catalogue REST API (`http://unitycatalog:8080/api/2.1/unity-catalog`, override with `UC_URL`):
catalogs, then schemas, then tables, cached for 5 seconds. Each card and its drawer show the full name
`catalog.schema.table`, MANAGED or EXTERNAL, the data source format, the storage location, the columns (type and nullability),
created and updated times and any table properties, plus a copy-paste Spark Connect snippet
(`SparkSession.builder.remote("sc://localhost:15002")`, `spark.table("catalog.schema.table")`).

**Schema and location only.** The portal image has no Delta reader, so there are no sample rows or profile for Delta tables:
open them in Spark or delta-rs to read data. The panel treats Unity Catalog like an optional service: when the extension is off
it says so in one line, when Unity Catalog does not answer (or answers something that is not JSON) it says that, and the rest of
the page is unaffected. `GET /api/delta` returns `{state: ok | off | unreachable | error, message, catalogs, tables}`.

## Adding components from outside the stack: `portal.d`

Every `portal.d/*.json` file holds a list of components that are merged after the generated ones. The files are local machine
configuration and are git-ignored; only `portal.d/.gitkeep` is tracked. They are re-read on each request, so no restart is needed.

```json
[
  {
    "key": "jenkins",
    "label": "Jenkins",
    "role": "Builds and deploys the data products.",
    "group": "Delivery line",
    "url": "http://127.0.0.1:8091",
    "probeUrl": "http://127.0.0.1:8091/login",
    "login": {"user": "admin", "passwordNote": "in ~/.config/jenkins.env"},
    "note": "optional free text"
  }
]
```

- `key` (`[a-z0-9][a-z0-9_-]*`, unique) and `label` are required; `group` defaults to *Extensions* and any new name becomes a section.
- `login.password` gives the card Reveal and Copy buttons; `login.passwordNote` shows a sentence instead (use it when the
  secret lives elsewhere). Only put throwaway passwords in `password`.
- `probeUrl` is checked **by your browser** (the portal container cannot see your host's `127.0.0.1`), so such a card says
  "checked by your browser" and a browser check only proves that something answers. Add `internalProbe` (a URL reachable from the
  portal container, for example `http://some-service:8080/health`) to have the portal check it server-side.
- A malformed or duplicate entry is skipped and reported in a banner on the page.

## How it works and what it will not do

`./lakehouse up` (and any launcher command that loads the stack) rewrites `.pattern/portal.json` from the service catalogue,
the profiles and extensions in effect, and `.env`. That file holds the generated logins, so it is owner-only and git-ignored; the
container mounts it read-only, together with `portal.d`. The server then:

| Endpoint | Purpose |
| --- | --- |
| `GET /` | the page (fresh CSP nonce on every load) |
| `GET /api/services` | catalogue without passwords or tokens, plus a server-side status per service (HTTP 2xx, 3xx, 401 or 403 is up; refused, timeout or 5xx is down; 2 s timeout, probes in parallel) |
| `GET /api/secret/<key>` | the password of one service; needs the header `X-Portal: 1` |
| `GET /api/products` | tables of the `iceberg` catalogue with facts (cached 5 s); says so when Trino is unreachable |
| `GET /api/table?schema=&table=&limit=` | columns, profile, sample rows (default 20, at most 200) and snippets |

Safety properties, each covered by `tests/test_portal.py`:

- loopback only: the port binds to `127.0.0.1`, and any request whose `Host` is not `localhost`, `127.0.0.1` or `[::1]` is refused
  (DNS rebinding); no CORS headers are sent, `/api/secret` also refuses cross-site fetches, and responses are `no-store`;
- read-only: no endpoint accepts SQL; schema and table names must match `^[A-Za-z_][A-Za-z0-9_]{0,63}$`, and the only statements
  ever sent to Trino are `SELECT`s built from validated names, as user `portal`;
- errors are JSON `{"error": ...}`, never a stack trace; with Trino down the page still loads and the data section says so.

Honest limits: the credentials are the local development credentials from `.env`, shown to anyone who can open this page on
this machine; the portal does not authenticate users. With the `secure` extension Trino refuses queries without a signed
capability token, so the data section will report an error there. Browser-side checks cannot tell a 500 from a 200.
