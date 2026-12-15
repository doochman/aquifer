#!/usr/bin/env python3
"""AQUIFER portal: one page that links, logs in to and looks inside every component of the local platform.

Standard library only. Read-only by construction: the only Trino statements it ever builds are SELECTs
over identifiers that matched a strict pattern, and nothing a client sends is ever treated as SQL.
"""
from __future__ import annotations

import base64
import datetime
import decimal
import json
import math
import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

HERE = Path(__file__).resolve().parent
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
SERVICE_KEY = re.compile(r"^[a-z0-9][a-z0-9_-]{0,40}$")
ALLOWED_HOSTS = {"localhost", "127.0.0.1", "[::1]"}
HIDDEN_SCHEMAS = {"information_schema", "system"}
PROBE_TIMEOUT = 2.0
DEFAULT_LIMIT, MAX_LIMIT = 20, 200
MAX_CELL_CHARS = 2000
STATUS_TTL, PRODUCTS_TTL = 3.0, 5.0
UC_TIMEOUT, UC_MAX_PAGES = 3.0, 20
UC_DEFAULT_URL = "http://unitycatalog:8080/api/2.1/unity-catalog"
GROUP_ORDER = ["Platform", "Orchestration", "Analytics", "Streaming", "Observability", "Extensions"]
EXTRA_FIELDS = ("role", "group", "url", "probeUrl", "internalProbe", "note")
FACT_FIELDS = (("fabric.product", "product"), ("fabric.lane", "lane"), ("fabric.version", "version"), ("fabric.bundle_sha256", "bundleSha256"),
               ("fabric.code_digest", "codeDigest"), ("fabric.source_commit", "sourceCommit"), ("fabric.contract_sha256", "contractSha256"),
               ("fabric.deployed_at", "deployedAt"))
ORDERED_TYPES = ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal", "date", "timestamp", "time")
COMPARABLE_TYPES = ORDERED_TYPES + ("varchar", "char", "boolean", "varbinary", "uuid")
ISO_NOW = "%Y-%m-%dT%H:%M:%SZ"


# --------------------------------------------------------------------------- pure helpers

def valid_identifier(value: Any) -> bool:
    return isinstance(value, str) and IDENTIFIER.fullmatch(value) is not None  # fullmatch: "$" would accept a trailing newline


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def json_safe(value: Any, depth: int = 0) -> Any:
    """Anything a Trino row can hold, as something json.dumps accepts and a browser can show."""
    if isinstance(value, str):
        return value[:MAX_CELL_CHARS] + "..." if len(value) > MAX_CELL_CHARS else value
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)[:256]).decode("ascii")
    if isinstance(value, (list, tuple, set)) and depth < 6:
        return [json_safe(item, depth + 1) for item in value]
    if isinstance(value, dict) and depth < 6:
        return {str(key): json_safe(item, depth + 1) for key, item in value.items()}
    return str(value)[:MAX_CELL_CHARS]


def classify_status(code: int, error: str = "") -> Tuple[str, str]:
    """(status, detail) for one probe. An answered 401/403 still proves the service is up."""
    if error or code <= 0:
        return "down", error or "no answer"
    if 200 <= code < 400 or code in (401, 403):
        return "up", f"HTTP {code}"
    return "down", f"HTTP {code}"


def host_allowed(header: Optional[str]) -> bool:
    """Only loopback names may address the portal; anything else is a DNS-rebinding attempt."""
    if not header:
        return False
    host = header.strip().lower()
    if host.startswith("["):
        host = host.split("]", 1)[0] + "]"
    elif host.count(":") == 1:
        host = host.rsplit(":", 1)[0]
    return host in ALLOWED_HOSTS


def _query_pairs(url: str) -> List[Tuple[str, str]]:
    return urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)


def has_token(url: str) -> bool:
    return any(key == "token" for key, _ in _query_pairs(url))


def strip_token(url: str) -> str:
    """The URL without a `token` query parameter, so notebook tokens never travel in the catalogue."""
    parts = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode([(k, v) for k, v in _query_pairs(url) if k != "token"])))


def _http_url(value: Any) -> bool:
    return isinstance(value, str) and re.match(r"^https?://[^\s]+$", value) is not None


def clean_extra(entry: Any) -> Tuple[Optional[dict], str]:
    """Validate one portal.d entry. Returns (service, "") or (None, reason)."""
    if not isinstance(entry, dict):
        return None, "entry is not an object"
    key = entry.get("key")
    if not isinstance(key, str) or not SERVICE_KEY.fullmatch(key):
        return None, "key must match [a-z0-9][a-z0-9_-]{0,40}"
    if not isinstance(entry.get("label"), str) or not entry["label"].strip():
        return None, f"{key}: label is required"
    service: Dict[str, Any] = {"key": key, "label": entry["label"][:120], "role": "", "group": "Extensions", "url": "", "probeUrl": "",
                               "internalProbe": "", "note": "", "login": None, "source": "portal.d"}
    for field in EXTRA_FIELDS:
        value = entry.get(field)
        if value in (None, ""):
            continue
        if not isinstance(value, str) or len(value) > 500:
            return None, f"{key}: {field} must be a short string"
        if field in ("url", "probeUrl", "internalProbe") and not _http_url(value):
            return None, f"{key}: {field} must be an http(s) URL"
        service[field] = value
    login = entry.get("login")
    if login is not None:
        if not isinstance(login, dict) or any(not isinstance(login.get(name, ""), str) for name in ("user", "password", "passwordNote")):
            return None, f"{key}: login must hold strings"
        service["login"] = {name: login[name] for name in ("user", "password", "passwordNote") if login.get(name)}
    return service, ""


def merge_catalogue(generated: Sequence[dict], extras: Sequence[Any]) -> Tuple[List[dict], List[str]]:
    """Generated services first, then portal.d entries; a bad or duplicate extra is skipped and reported."""
    services = [dict(item) for item in generated]
    taken = {item.get("key") for item in services}
    warnings: List[str] = []
    for entry in extras:
        service, reason = clean_extra(entry)
        if service is None:
            warnings.append(reason)
        elif service["key"] in taken:
            warnings.append(f"{service['key']}: key already used, entry ignored")
        else:
            taken.add(service["key"])
            services.append(service)
    return services, warnings


def group_rank(group: str) -> int:
    return GROUP_ORDER.index(group) if group in GROUP_ORDER else len(GROUP_ORDER)


def public_service(service: dict) -> dict:
    """What a browser may see: no password, no token."""
    login = service.get("login") or None
    shown = None
    if login:
        shown = {"user": login.get("user", ""), "hasPassword": bool(login.get("password")), "secretLabel": login.get("secretLabel", "Password")}
        if login.get("passwordNote"):
            shown["passwordNote"] = login["passwordNote"]
    url = service.get("url", "")
    tokenised = has_token(url)
    result = {name: service.get(name, "") for name in ("key", "label", "role", "group", "probeUrl", "note", "connection")}
    result.update({"url": strip_token(url) if tokenised else url, "openVia": f"/open/{service['key']}" if tokenised else "",
                   "login": shown, "serverProbe": bool(service.get("internalProbe")), "source": service.get("source", "aquifer")})
    return result


def secret_for(service: dict) -> Optional[str]:
    return (service.get("login") or {}).get("password") or None


def trino_timestamp_to_iso(value: Any) -> Optional[str]:
    """'2026-12-02 13:32:01.523 UTC' -> '2026-12-02T13:32:01.523Z'; unknown shapes come back unchanged."""
    if not isinstance(value, str) or not value:
        return None
    match = re.match(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}(?:\.\d+)?)\s*(UTC|Z|[+-]\d{2}:\d{2})?$", value)
    if not match:
        return value
    zone = match.group(3)
    return f"{match.group(1)}T{match.group(2)}{'Z' if zone in (None, 'UTC', 'Z') else zone}"


def type_kind(data_type: str) -> str:
    """'ordered' (min/max make sense), 'comparable' (distinct count only) or 'opaque' (arrays, maps, rows, json)."""
    base = data_type.strip().lower()
    if base.startswith(ORDERED_TYPES):
        return "ordered"
    return "comparable" if base.startswith(COMPARABLE_TYPES) else "opaque"


def build_profile_sql(schema: str, table: str, columns: Sequence[Tuple[str, str]], exact: bool = True) -> str:
    """One aggregate query for the whole table: row count, then nulls/distinct/min/max per column."""
    if not (valid_identifier(schema) and valid_identifier(table)):
        raise ValueError("invalid identifier")
    distinct = "count(DISTINCT {c})" if exact else "approx_distinct({c})"
    parts = ["count(*) AS total"]
    for index, (name, data_type) in enumerate(columns):
        column, kind = quote_identifier(name), type_kind(data_type)
        parts.append(f"count_if({column} IS NULL) AS n{index}")
        if kind != "opaque":
            parts.append(distinct.format(c=column) + f" AS d{index}")
        if kind == "ordered":
            parts.append(f"CAST(min({column}) AS varchar) AS lo{index}")
            parts.append(f"CAST(max({column}) AS varchar) AS hi{index}")
    return f"SELECT {', '.join(parts)} FROM iceberg.{quote_identifier(schema)}.{quote_identifier(table)}"


def read_profile(columns: Sequence[Tuple[str, str]], names: Sequence[str], row: Sequence[Any], exact: bool) -> dict:
    values = dict(zip(names, row))
    profile: Dict[str, Any] = {}
    for index, (name, data_type) in enumerate(columns):
        kind = type_kind(data_type)
        profile[name] = {"nulls": values.get(f"n{index}"), "distinct": values.get(f"d{index}"),
                         "min": values.get(f"lo{index}") if kind == "ordered" else None, "max": values.get(f"hi{index}") if kind == "ordered" else None}
    return {"rows": values.get("total"), "exact": exact, "columns": profile}


def snippets(schema: str, table: str, trino_port: int) -> List[dict]:
    qualified = f"iceberg.{schema}.{table}"
    return [
        {"title": "Trino SQL", "language": "sql", "code": f"SELECT * FROM {qualified} LIMIT 20;"},
        {"title": "Launcher shell", "language": "sh", "code": f'./lakehouse sql "SELECT * FROM {schema}.{table} LIMIT 20"'},
        {"title": "Python (trino client)", "language": "python",
         "code": ("# pip install trino\nfrom trino.dbapi import connect\n"
                  f'cur = connect(host="localhost", port={trino_port}, user="me", catalog="iceberg", schema="{schema}").cursor()\n'
                  f'cur.execute("SELECT * FROM {table} LIMIT 20")\nprint(cur.fetchall())')},
        {"title": "DuckDB shell", "language": "sh", "code": f'./lakehouse duckdb "SELECT * FROM lake.{schema}.{table} LIMIT 20"'},
        {"title": "Snapshot history (time travel)", "language": "sql",
         "code": f'SELECT snapshot_id, committed_at, operation FROM iceberg.{schema}."{table}$snapshots" ORDER BY committed_at DESC;'},
    ]


def parse_limit(raw: Optional[str]) -> int:
    if raw in (None, ""):
        return DEFAULT_LIMIT
    if not re.fullmatch(r"[0-9]{1,4}", raw):
        raise ValueError("limit must be a whole number")
    return max(1, min(MAX_LIMIT, int(raw)))


# --------------------------------------------------------------------------- catalogue

class Catalogue:
    """The generated catalogue plus operator additions in portal.d/*.json, re-read on every use."""

    def __init__(self, generated: Path, extra_dir: Path) -> None:
        self.generated, self.extra_dir = Path(generated), Path(extra_dir)

    def load(self) -> dict:
        try:
            document = json.loads(self.generated.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            document = {}
        if not isinstance(document, dict):
            document = {}
        extras: List[Any] = []
        warnings: List[str] = []
        if self.extra_dir.is_dir():
            for path in sorted(self.extra_dir.glob("*.json")):
                try:
                    content = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError) as error:
                    warnings.append(f"{path.name}: cannot read ({error.__class__.__name__})")
                    continue
                if isinstance(content, list):
                    extras.extend(content)
                else:
                    warnings.append(f"{path.name}: expected a JSON list")
        services, problems = merge_catalogue(document.get("services", []), extras)
        services.sort(key=lambda item: group_rank(item.get("group", "")))
        return {"project": document.get("project", ""), "trinoPort": document.get("trinoPort"),
                "services": services, "warnings": warnings + problems, "generated": bool(document)}

    def find(self, key: str) -> Optional[dict]:
        return next((service for service in self.load()["services"] if service.get("key") == key), None)


# --------------------------------------------------------------------------- probes

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())


def probe(url: str, timeout: float = PROBE_TIMEOUT) -> Tuple[int, str, bytes]:
    try:
        with _OPENER.open(url, timeout=timeout) as response:
            return response.status, "", response.read(65536)
    except urllib.error.HTTPError as error:
        error.close()
        return error.code, "", b""
    except Exception as error:  # refused, DNS, timeout: all mean "not answering"
        return 0, error.__class__.__name__, b""


def probe_service(service: dict) -> dict:
    url = service.get("internalProbe") or ""
    if not url:
        return {"key": service["key"], "status": "unknown", "detail": "checked by your browser", "checkedBy": "browser"}
    started = time.monotonic()
    code, error, body = probe(url)
    status, detail = classify_status(code, error)
    result = {"key": service["key"], "status": status, "detail": detail, "checkedBy": "portal", "ms": int((time.monotonic() - started) * 1000)}
    if status == "up" and url.endswith("/v1/info"):
        try:
            info = json.loads(body)
            result["version"] = (info.get("nodeVersion") or {}).get("version")
            if info.get("starting"):
                result["status"], result["detail"] = "starting", "Trino is still starting"
        except ValueError:
            pass
    return result


# --------------------------------------------------------------------------- Trino

class TrinoError(Exception):
    pass


class TrinoUnavailable(TrinoError):
    pass


class Trino:
    """Minimal Trino HTTP protocol client: POST /v1/statement, then follow nextUri."""

    def __init__(self, base: str, user: str = "portal", catalog: str = "iceberg") -> None:
        self.base = base.rstrip("/")
        self.headers = {"X-Trino-User": user, "X-Trino-Catalog": catalog, "X-Trino-Source": "aquifer-portal"}

    def execute(self, sql: str, timeout: float = 60.0) -> Tuple[List[dict], List[list]]:
        deadline = time.monotonic() + timeout
        request = urllib.request.Request(self.base + "/v1/statement", data=sql.encode("utf-8"), headers=self.headers, method="POST")
        columns: List[dict] = []
        rows: List[list] = []
        payload = self._send(request)
        while True:
            if "error" in payload:
                raise TrinoError(str(payload["error"].get("message", "query failed"))[:300])
            if payload.get("columns") and not columns:
                columns = [{"name": column["name"], "type": column.get("type", "")} for column in payload["columns"]]
            rows.extend(payload.get("data") or [])
            next_uri = payload.get("nextUri")
            if not next_uri:
                return columns, rows
            if time.monotonic() > deadline:
                raise TrinoError("query timed out")
            if not payload.get("data"):
                time.sleep(0.1)
            payload = self._send(urllib.request.Request(next_uri, headers=self.headers))

    def _send(self, request: urllib.request.Request) -> dict:
        try:
            with _OPENER.open(request, timeout=30) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            error.close()
            if error.code in (502, 503, 504):
                raise TrinoUnavailable(f"Trino answered HTTP {error.code}")
            raise TrinoError(f"Trino answered HTTP {error.code}")
        except (urllib.error.URLError, OSError, ValueError) as error:
            raise TrinoUnavailable(f"Trino is unreachable at {self.base} ({error.__class__.__name__})")


class Products:
    """Every table in the iceberg catalogue, with facts; a table is a data product when it carries `fabric.product`."""

    def __init__(self, trino: Trino, ttl: float = PRODUCTS_TTL) -> None:
        self.trino, self.ttl = trino, ttl
        self._lock = threading.Lock()
        self._cached: Optional[dict] = None
        self._at = 0.0

    def get(self) -> dict:
        with self._lock:
            if self._cached is not None and time.monotonic() - self._at < self.ttl:
                return self._cached
            self._cached = self._collect()
            self._at = time.monotonic()
            return self._cached

    def row_hint(self, schema: str, table: str) -> Optional[int]:
        for item in (self._cached or {}).get("items", []):
            if item["schema"] == schema and item["table"] == table:
                return item.get("rows")
        return None

    def _collect(self) -> dict:
        moment = datetime.datetime.now(datetime.timezone.utc).strftime(ISO_NOW)
        try:
            _, tables = self.trino.execute("SELECT table_schema, table_name FROM iceberg.information_schema.tables "
                                           "WHERE table_schema <> 'information_schema' AND table_type = 'BASE TABLE' ORDER BY 1, 2")
            _, widths = self.trino.execute("SELECT table_schema, table_name, count(*) FROM iceberg.information_schema.columns "
                                           "WHERE table_schema <> 'information_schema' GROUP BY 1, 2")
        except TrinoUnavailable as error:
            return {"available": False, "error": str(error), "generatedAt": moment, "items": []}
        except TrinoError as error:
            return {"available": False, "error": f"Trino rejected the catalogue query: {error}", "generatedAt": moment, "items": []}
        width = {(schema, name): count for schema, name, count in widths}
        wanted = [(schema, name) for schema, name in tables if schema not in HIDDEN_SCHEMAS]
        with ThreadPoolExecutor(max_workers=4) as pool:
            items = list(pool.map(lambda pair: self._describe(pair[0], pair[1], width.get(pair)), wanted))
        items.sort(key=lambda item: (not item["isProduct"], (item["product"] or "").lower(), item["schema"], item["table"]))
        return {"available": True, "error": None, "generatedAt": moment, "items": items}

    def _describe(self, schema: str, table: str, columns: Optional[int]) -> dict:
        item: Dict[str, Any] = {"schema": schema, "table": table, "isProduct": False, "product": None, "lane": None, "version": None,
                                "bundleSha256": None, "codeDigest": None, "sourceCommit": None, "contractSha256": None, "deployedAt": None,
                                "rows": None, "columns": columns, "lastUpdated": None, "description": None, "facts": {}, "properties": {}, "error": None}
        if not (valid_identifier(schema) and valid_identifier(table)):
            item["error"] = "name not supported by the portal"
            return item
        target = f"iceberg.{quote_identifier(schema)}"
        try:
            item["rows"] = int(self.trino.execute(f"SELECT count(*) FROM {target}.{quote_identifier(table)}")[1][0][0])
            snapshots = self.trino.execute(f"SELECT max(committed_at) FROM {target}.{quote_identifier(table + '$snapshots')}")[1]
            item["lastUpdated"] = trino_timestamp_to_iso(snapshots[0][0]) if snapshots else None
            item["properties"] = {key: value for key, value in self.trino.execute(f"SELECT key, value FROM {target}.{quote_identifier(table + '$properties')}")[1]}
        except TrinoError as error:
            item["error"] = str(error)
            return item
        properties = item["properties"]
        item["facts"] = {key: value for key, value in properties.items() if key.startswith("fabric.")}
        item["description"] = properties.get("comment")
        item["isProduct"] = bool(properties.get("fabric.product"))
        for key, name in FACT_FIELDS:
            item[name] = properties.get(key)
        return item


# --------------------------------------------------------------------------- Unity Catalog (Delta)

class UnityError(Exception):
    pass


class UnityUnavailable(UnityError):
    pass


def ms_to_iso(value: Any) -> Optional[str]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return datetime.datetime.fromtimestamp(value / 1000.0, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    except (OverflowError, OSError, ValueError):
        return None


def uc_table(raw: Any) -> Optional[dict]:
    """One Unity Catalog table as the portal shows it; None when the entry has no usable name."""
    if not isinstance(raw, dict) or not isinstance(raw.get("name"), str):
        return None
    catalog, schema, name = (str(raw.get(key) or "") for key in ("catalog_name", "schema_name", "name"))
    columns = []
    for column in raw.get("columns") if isinstance(raw.get("columns"), list) else []:
        if isinstance(column, dict) and isinstance(column.get("name"), str):
            columns.append({"name": column["name"], "type": str(column.get("type_text") or column.get("type_name") or ""), "nullable": column.get("nullable") is not False})
    properties = raw.get("properties") if isinstance(raw.get("properties"), dict) else {}
    return {"fullName": f"{catalog}.{schema}.{name}", "catalog": catalog, "schema": schema, "table": name, "tableType": raw.get("table_type"),
            "format": raw.get("data_source_format"), "location": raw.get("storage_location"), "columns": columns, "hasColumns": isinstance(raw.get("columns"), list),
            "createdAt": ms_to_iso(raw.get("created_at")), "updatedAt": ms_to_iso(raw.get("updated_at")), "comment": raw.get("comment"),
            "properties": {str(key): str(value) for key, value in properties.items()}}


class UnityCatalog:
    """Read-only view of the Unity Catalog REST API: catalogs, schemas and tables with their metadata (never the data files)."""

    def __init__(self, base: str, ttl: float = PRODUCTS_TTL) -> None:
        self.base, self.ttl = base.rstrip("/"), ttl
        self._lock = threading.Lock()
        self._cached: Optional[dict] = None
        self._at = 0.0

    def get(self) -> dict:
        with self._lock:
            if self._cached is not None and time.monotonic() - self._at < self.ttl:
                return self._cached
            self._cached = self._collect()
            self._at = time.monotonic()
            return self._cached

    def _fetch(self, path: str, params: Dict[str, str], key: str) -> List[Any]:
        """All pages of one list call. `key` is the array member of the response."""
        items: List[Any] = []
        token = ""
        for _ in range(UC_MAX_PAGES):
            query = dict(params, **({"page_token": token} if token else {}))
            url = f"{self.base}{path}" + ("?" + urllib.parse.urlencode(query) if query else "")
            try:
                with _OPENER.open(url, timeout=UC_TIMEOUT) as response:
                    document = json.loads(response.read(8 * 1024 * 1024))
            except urllib.error.HTTPError as error:
                error.close()
                raise UnityError(f"Unity Catalog answered HTTP {error.code} for {path}")
            except ValueError:
                raise UnityError(f"Unity Catalog answered something that is not valid JSON for {path}")
            except (urllib.error.URLError, OSError) as error:
                raise UnityUnavailable(f"Unity Catalog is unreachable at {self.base} ({error.__class__.__name__})")
            if not isinstance(document, dict) or not isinstance(document.get(key, []), list):
                raise UnityError(f"Unity Catalog answered an unexpected document for {path}")
            items.extend(document.get(key, []))
            token = document.get("next_page_token") or ""
            if not token:
                break
        return items

    def _collect(self) -> dict:
        moment = datetime.datetime.now(datetime.timezone.utc).strftime(ISO_NOW)
        result: Dict[str, Any] = {"state": "ok", "message": None, "generatedAt": moment, "catalogs": [], "tables": []}
        try:
            for catalog in self._fetch("/catalogs", {}, "catalogs"):
                name = catalog.get("name") if isinstance(catalog, dict) else None
                if not isinstance(name, str):
                    continue
                schemas = []
                for schema in self._fetch("/schemas", {"catalog_name": name}, "schemas"):
                    schema_name = schema.get("name") if isinstance(schema, dict) else None
                    if not isinstance(schema_name, str):
                        continue
                    schemas.append(schema_name)
                    for raw in self._fetch("/tables", {"catalog_name": name, "schema_name": schema_name}, "tables"):
                        table = uc_table(raw)
                        if table:
                            result["tables"].append(table)
                result["catalogs"].append({"name": name, "schemas": schemas})
            with ThreadPoolExecutor(max_workers=4) as pool:  # a list call may omit columns; ask for the table itself then
                result["tables"] = list(pool.map(self._complete, result["tables"]))
        except UnityUnavailable as error:
            result.update(state="unreachable", message=str(error), catalogs=[], tables=[])
        except UnityError as error:
            result.update(state="error", message=str(error), catalogs=[], tables=[])
        result["tables"].sort(key=lambda item: item["fullName"].lower())
        return result

    def _complete(self, table: dict) -> dict:
        if not table.pop("hasColumns"):
            try:
                path = "/tables/" + urllib.parse.quote(table["fullName"], safe="")
                with _OPENER.open(self.base + path, timeout=UC_TIMEOUT) as response:
                    detail = uc_table(json.loads(response.read(8 * 1024 * 1024)))
                if detail:
                    detail.pop("hasColumns", None)
                    return detail
            except (urllib.error.URLError, OSError, ValueError):
                pass
        return table


def table_detail(trino: Trino, schema: str, table: str, limit: int, with_profile: bool, exact: bool, trino_port: int) -> dict:
    _, described = trino.execute("SELECT column_name, data_type FROM iceberg.information_schema.columns "
                                 f"WHERE table_schema = '{schema}' AND table_name = '{table}' ORDER BY ordinal_position")
    if not described:
        raise LookupError("table not found")
    columns = [(name, data_type) for name, data_type in described]
    _, rows = trino.execute(f"SELECT * FROM iceberg.{quote_identifier(schema)}.{quote_identifier(table)} LIMIT {int(limit)}")
    result: Dict[str, Any] = {"schema": schema, "table": table, "columns": [{"name": name, "type": data_type} for name, data_type in columns],
                              "limit": limit, "rows": [[json_safe(cell) for cell in row] for row in rows], "profile": None, "profileError": None,
                              "snippets": snippets(schema, table, trino_port)}
    if with_profile:
        try:
            names, values = trino.execute(build_profile_sql(schema, table, columns, exact))
            result["profile"] = read_profile(columns, [column["name"] for column in names], values[0] if values else [], exact)
        except TrinoUnavailable:
            raise
        except TrinoError as error:
            result["profileError"] = str(error)
    return result


# --------------------------------------------------------------------------- HTTP

class Portal:
    def __init__(self, catalogue: Catalogue, trino_base: str, index: Path = HERE / "index.html", unity_base: str = UC_DEFAULT_URL) -> None:
        self.catalogue, self.index = catalogue, Path(index)
        self.trino = Trino(trino_base)
        self.products = Products(self.trino)
        self.unity = UnityCatalog(unity_base)
        self.query_slots = threading.BoundedSemaphore(4)
        self._status_lock = threading.Lock()
        self._status: Dict[str, dict] = {}
        self._status_at = 0.0

    def delta_payload(self) -> dict:
        """Delta tables from Unity Catalog. Without a `unitycatalog` entry in the catalogue the extension is off, which is said plainly."""
        document = self.catalogue.load()
        if document["generated"] and not any(service.get("key") == "unitycatalog" for service in document["services"]):
            return {"state": "off", "message": "Unity Catalog is not part of this stack (the databricks extension is off).", "catalogs": [], "tables": [],
                    "generatedAt": datetime.datetime.now(datetime.timezone.utc).strftime(ISO_NOW)}
        return self.unity.get()

    def services_payload(self) -> dict:
        document = self.catalogue.load()
        services = document["services"]
        with self._status_lock:
            if time.monotonic() - self._status_at >= STATUS_TTL or set(self._status) != {service["key"] for service in services}:
                with ThreadPoolExecutor(max_workers=max(1, min(12, len(services)))) as pool:
                    self._status = {result["key"]: result for result in pool.map(probe_service, services)}
                self._status_at = time.monotonic()
            status = dict(self._status)
        shown = []
        for service in services:
            entry = public_service(service)
            entry["health"] = status.get(service["key"], {"status": "unknown"})
            shown.append(entry)
        return {"project": document["project"], "services": shown, "warnings": document["warnings"], "generated": document["generated"],
                "checkedAt": datetime.datetime.now(datetime.timezone.utc).strftime(ISO_NOW)}


def make_handler(portal: Portal):
    class Handler(BaseHTTPRequestHandler):
        server_version = "AquiferPortal/1"
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - signature fixed by the base class
            if os.environ.get("PORTAL_ACCESS_LOG"):
                super().log_message(format, *args)

        def _send(self, status: int, body: bytes, content_type: str, extra: Optional[Dict[str, str]] = None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Frame-Options", "DENY")
            for name, value in (extra or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _json(self, status: int, payload: Any) -> None:
            self._send(status, json.dumps(payload, default=str).encode("utf-8"), "application/json; charset=utf-8")

        def _fail(self, status: int, message: str) -> None:
            self._json(status, {"error": message})

        def do_POST(self) -> None:
            self.close_connection = True  # the request body is never read
            self._fail(405, "read-only portal")

        do_PUT = do_DELETE = do_PATCH = do_POST

        def do_HEAD(self) -> None:
            self.do_GET()

        def do_GET(self) -> None:
            try:
                self._route()
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception:  # never leak a stack trace to the browser
                self._fail(500, "internal error; see the portal container logs")

        def _route(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            path, query = parsed.path, urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            if not host_allowed(self.headers.get("Host")):
                self._fail(403, "this portal only answers on localhost, 127.0.0.1 or [::1]")
            elif path == "/healthz":
                self._send(200, b"ok\n", "text/plain; charset=utf-8")
            elif path == "/":
                self._index()
            elif path == "/api/services":
                self._json(200, portal.services_payload())
            elif path.startswith("/api/secret/"):
                self._secret(path[len("/api/secret/"):])
            elif path.startswith("/open/"):
                self._open(path[len("/open/"):])
            elif path == "/api/products":
                self._json(200, portal.products.get())
            elif path == "/api/delta":
                self._json(200, portal.delta_payload())
            elif path == "/api/table":
                self._table(query)
            else:
                self._fail(404, "not found")

        def _same_origin(self) -> bool:
            return self.headers.get("Sec-Fetch-Site", "same-origin") in ("same-origin", "none")

        def _index(self) -> None:
            nonce = secrets.token_urlsafe(16)
            try:
                page = portal.index.read_text(encoding="utf-8").replace("{{NONCE}}", nonce)
            except OSError:
                self._fail(500, "index.html is missing")
                return
            policy = ("default-src 'none'; script-src 'nonce-%s'; style-src 'unsafe-inline'; img-src data:; "
                      "connect-src 'self' http://localhost:* http://127.0.0.1:*; base-uri 'none'; form-action 'none'; frame-ancestors 'none'" % nonce)
            self._send(200, page.encode("utf-8"), "text/html; charset=utf-8", {"Content-Security-Policy": policy})

        def _secret(self, key: str) -> None:
            if self.headers.get("X-Portal") != "1" or not self._same_origin():
                self._fail(403, "same-origin requests only")
                return
            service = portal.catalogue.find(key)
            if service is None:
                self._fail(404, "unknown service")
                return
            password = secret_for(service)
            if password is None:
                self._fail(404, "this service has no stored password")
            else:
                self._json(200, {"password": password})

        def _open(self, key: str) -> None:
            service = portal.catalogue.find(key) if self._same_origin() else None
            if service is None or not service.get("url"):
                self._fail(404, "unknown service")
                return
            self._send(302, b"", "text/plain; charset=utf-8", {"Location": service["url"]})

        def _table(self, query: Dict[str, List[str]]) -> None:
            schema, table = (query.get("schema") or [""])[0], (query.get("table") or [""])[0]
            if not (valid_identifier(schema) and valid_identifier(table)):
                self._fail(400, "schema and table must match [A-Za-z_][A-Za-z0-9_]{0,63}")
                return
            try:
                limit = parse_limit((query.get("limit") or [None])[0])
            except ValueError as error:
                self._fail(400, str(error))
                return
            with_profile = (query.get("profile") or ["1"])[0] != "0"
            hint = portal.products.row_hint(schema, table)
            port = int(portal.catalogue.load().get("trinoPort") or 8080)
            try:
                with portal.query_slots:
                    detail = table_detail(portal.trino, schema, table, limit, with_profile, hint is None or hint <= 5_000_000, port)
            except LookupError:
                self._fail(404, "table not found in the iceberg catalogue")
            except TrinoUnavailable as error:
                self._fail(503, str(error))
            except TrinoError as error:
                self._fail(502, f"Trino could not read the table: {error}")
            else:
                self._json(200, detail)

    return Handler


def make_server(host: str, port: int, catalogue: Path, extra_dir: Path, trino_base: str, index: Path = HERE / "index.html",
                unity_base: str = UC_DEFAULT_URL) -> ThreadingHTTPServer:
    portal = Portal(Catalogue(catalogue, extra_dir), trino_base, index, unity_base)
    server = ThreadingHTTPServer((host, port), make_handler(portal))
    server.daemon_threads = True
    server.portal = portal  # type: ignore[attr-defined]
    return server


def main() -> None:
    server = make_server(os.environ.get("PORTAL_BIND", "0.0.0.0"), int(os.environ.get("PORTAL_PORT", "8080")),
                         Path(os.environ.get("PORTAL_CATALOGUE", "/etc/portal/catalogue.json")), Path(os.environ.get("PORTAL_EXTRA", "/etc/portal/extra")),
                         os.environ.get("TRINO_URL", "http://trino:8080"), unity_base=os.environ.get("UC_URL", UC_DEFAULT_URL))
    print("portal listening on", server.server_address, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
