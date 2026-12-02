"""Unit tests for the portal server and its catalogue. They need no Docker, no Trino and no network beyond loopback."""
import base64
import datetime
import decimal
import importlib.util
import json
import re
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "patterns"))

import lakehouse as L  # noqa: E402

_spec = importlib.util.spec_from_file_location("portal_server", ROOT / "portal" / "server.py")
P = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(P)

try:
    import yaml  # noqa: F401
    HAVE_YAML = True
except ImportError:
    HAVE_YAML = False


class IdentifierAndRowTests(unittest.TestCase):
    def test_identifiers_are_strict(self):
        for good in ("shop", "_x", "a1_b2", "a" * 64):
            self.assertTrue(P.valid_identifier(good), good)
        for bad in ("", "1a", "a-b", "a b", 'a"b', "a;drop", "a.b", "a" * 65, "é", None, 5, "a\n"):
            self.assertFalse(P.valid_identifier(bad), repr(bad))

    def test_quote_identifier_doubles_quotes(self):
        self.assertEqual(P.quote_identifier("t$snapshots"), '"t$snapshots"')
        self.assertEqual(P.quote_identifier('a"b'), '"a""b"')

    def test_rows_become_json_safe(self):
        row = [decimal.Decimal("12.50"), datetime.date(2026, 12, 2), datetime.datetime(2026, 12, 2, 1, 2, 3), b"\x00\xff", float("nan"), float("inf"),
               None, True, 7, {"k": decimal.Decimal("1")}, (1, b"a"), "x" * 5000]
        safe = P.json_safe(row)
        text = json.dumps(safe, allow_nan=False)
        self.assertEqual(safe[0], "12.50")
        self.assertEqual(safe[1], "2026-12-02")
        self.assertEqual(safe[2], "2026-12-02T01:02:03")
        self.assertEqual(base64.b64decode(safe[3]), b"\x00\xff")
        self.assertEqual(safe[4:6], ["nan", "inf"])
        self.assertEqual(safe[6:9], [None, True, 7])
        self.assertEqual(safe[9], {"k": "1"})
        self.assertEqual(safe[10], [1, "YQ=="])
        self.assertLessEqual(len(safe[11]), P.MAX_CELL_CHARS + 3)
        self.assertIn("2026-12-02", text)

    def test_limit_parsing(self):
        self.assertEqual(P.parse_limit(None), 20)
        self.assertEqual(P.parse_limit("50"), 50)
        self.assertEqual(P.parse_limit("9999"), 200)
        self.assertEqual(P.parse_limit("0"), 1)
        for bad in ("-1", "abc", "1e3", "5; drop", "20000"):
            with self.assertRaises(ValueError):
                P.parse_limit(bad)

    def test_trino_timestamps_become_iso(self):
        self.assertEqual(P.trino_timestamp_to_iso("2026-12-02 13:32:01.523 UTC"), "2026-12-02T13:32:01.523Z")
        self.assertEqual(P.trino_timestamp_to_iso("2026-12-02 13:32:01 +01:00"), "2026-12-02T13:32:01+01:00")
        self.assertIsNone(P.trino_timestamp_to_iso(None))


class ProfileSqlTests(unittest.TestCase):
    columns = [("id", "bigint"), ("name", "varchar"), ("tags", "array(varchar)"), ("seen", "timestamp(6) with time zone"), ('we"ird', "double")]

    def test_one_aggregate_query_with_type_aware_columns(self):
        sql = P.build_profile_sql("shop", "orders", self.columns)
        self.assertTrue(sql.startswith("SELECT count(*) AS total, "))
        self.assertTrue(sql.endswith('FROM iceberg."shop"."orders"'))
        self.assertIn("min(\"id\")", sql)
        self.assertNotIn("min(\"name\")", sql)  # strings get no min/max
        self.assertIn("count_if(\"tags\" IS NULL) AS n2", sql)
        self.assertNotIn("DISTINCT \"tags\"", sql)  # arrays cannot be compared
        self.assertIn('count(DISTINCT "we""ird")', sql)
        self.assertEqual(sql.count("SELECT"), 1)
        self.assertIn("approx_distinct(\"id\")", P.build_profile_sql("shop", "orders", self.columns, exact=False))

    def test_invalid_identifiers_never_reach_sql(self):
        for schema, table in (("a;b", "t"), ("s", 'x" OR 1=1 --'), ("", "t")):
            with self.assertRaises(ValueError):
                P.build_profile_sql(schema, table, self.columns)

    def test_profile_rows_map_back_to_columns(self):
        names = ["total", "n0", "d0", "lo0", "hi0", "n1", "d1"]
        profile = P.read_profile([("id", "bigint"), ("name", "varchar")], names, [10, 1, 9, "1", "10", 0, 4], True)
        self.assertEqual(profile["rows"], 10)
        self.assertEqual(profile["columns"]["id"], {"nulls": 1, "distinct": 9, "min": "1", "max": "10"})
        self.assertEqual(profile["columns"]["name"], {"nulls": 0, "distinct": 4, "min": None, "max": None})

    def test_snippets_use_the_host_port(self):
        code = {item["title"]: item["code"] for item in P.snippets("shop", "orders", 8096)}
        self.assertIn("iceberg.shop.orders", code["Trino SQL"])
        self.assertIn('./lakehouse sql "SELECT * FROM shop.orders', code["Launcher shell"])
        self.assertIn("port=8096", code["Python (trino client)"])


class StatusTests(unittest.TestCase):
    def test_classification(self):
        for code in (200, 204, 302, 401, 403):
            self.assertEqual(P.classify_status(code)[0], "up", code)
        for code in (404, 500, 502, 503):
            self.assertEqual(P.classify_status(code)[0], "down", code)
        self.assertEqual(P.classify_status(0, "URLError")[0], "down")
        self.assertEqual(P.classify_status(200, "Timeout")[0], "down")

    def test_probe_does_not_follow_redirects_and_reports_refusal(self):
        class Redirect(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(302)
                self.send_header("Location", "http://127.0.0.1:1/")
                self.send_header("Content-Length", "0")
                self.end_headers()
        server = HTTPServer(("127.0.0.1", 0), Redirect)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        status = P.probe_service({"key": "x", "internalProbe": f"http://127.0.0.1:{server.server_port}/"})
        self.assertEqual((status["status"], status["detail"]), ("up", "HTTP 302"))
        free = HTTPServer(("127.0.0.1", 0), Redirect)
        port = free.server_port
        free.server_close()
        self.assertEqual(P.probe_service({"key": "y", "internalProbe": f"http://127.0.0.1:{port}/"})["status"], "down")
        self.assertEqual(P.probe_service({"key": "z", "internalProbe": ""})["status"], "unknown")


class HostGuardTests(unittest.TestCase):
    def test_only_loopback_names_are_allowed(self):
        for good in ("localhost", "localhost:8099", "127.0.0.1:8099", "[::1]:8099", "[::1]", "LOCALHOST:1"):
            self.assertTrue(P.host_allowed(good), good)
        for bad in (None, "", "evil.example", "evil.example:8099", "127.0.0.1.evil.example", "localhost.evil.example", "10.0.0.5:8099", "[::2]:1", "0.0.0.0:8099"):
            self.assertFalse(P.host_allowed(bad), bad)


class CatalogueTests(unittest.TestCase):
    generated = [{"key": "trino", "label": "Trino", "group": "Platform", "url": "http://localhost:8096/ui/", "login": None},
                 {"key": "notebook", "label": "Jupyter", "group": "Analytics", "url": "http://localhost:8284/lab?token=SECRETTOKEN",
                  "login": {"user": "", "password": "SECRETTOKEN", "secretLabel": "Token"}},
                 {"key": "airflow", "label": "Airflow", "group": "Orchestration", "url": "http://localhost:8097/", "login": {"user": "admin", "password": "s3cret"}}]

    def test_public_view_never_carries_a_password_or_token(self):
        text = json.dumps([P.public_service(item) for item in self.generated])
        self.assertNotIn("s3cret", text)
        self.assertNotIn("SECRETTOKEN", text)
        airflow = P.public_service(self.generated[2])
        self.assertEqual(airflow["login"], {"user": "admin", "hasPassword": True, "secretLabel": "Password"})
        notebook = P.public_service(self.generated[1])
        self.assertEqual((notebook["url"], notebook["openVia"]), ("http://localhost:8284/lab", "/open/notebook"))

    def test_extras_are_validated_and_merged_after_generated(self):
        extras = [{"key": "jenkins", "label": "Jenkins", "group": "Delivery line", "url": "http://127.0.0.1:8091", "probeUrl": "http://127.0.0.1:8091/login",
                   "login": {"user": "admin", "passwordNote": "in ~/.config/x.env", "ignored": "x"}},
                  {"key": "cc", "label": "CC", "login": {"user": "a", "password": "pw"}},
                  {"key": "trino", "label": "Duplicate"},
                  {"key": "Bad Key", "label": "x"},
                  {"key": "nolabel"},
                  {"key": "js", "label": "js", "url": "javascript:alert(1)"},
                  "not an object"]
        services, warnings = P.merge_catalogue(self.generated, extras)
        self.assertEqual([item["key"] for item in services], ["trino", "notebook", "airflow", "jenkins", "cc"])
        self.assertEqual(len(warnings), 5)
        jenkins = services[3]
        self.assertEqual(jenkins["login"], {"user": "admin", "passwordNote": "in ~/.config/x.env"})
        self.assertIsNone(P.secret_for(jenkins))
        self.assertTrue(P.public_service(jenkins)["login"]["passwordNote"])
        self.assertFalse(P.public_service(jenkins)["login"]["hasPassword"])
        self.assertEqual(P.secret_for(services[4]), "pw")
        self.assertEqual(services[4]["group"], "Extensions")

    def test_catalogue_reads_portal_d_on_every_load(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "portal.json").write_text(json.dumps({"project": "p", "services": self.generated}))
            (root / "extra").mkdir()
            catalogue = P.Catalogue(root / "portal.json", root / "extra")
            self.assertEqual(len(catalogue.load()["services"]), 3)
            (root / "extra" / "a.json").write_text(json.dumps([{"key": "one", "label": "One"}]))
            (root / "extra" / "broken.json").write_text("{nope")
            (root / "extra" / "obj.json").write_text("{}")
            loaded = catalogue.load()
            self.assertEqual([item["key"] for item in loaded["services"]][-1], "one")
            self.assertEqual(len(loaded["warnings"]), 2)
            self.assertEqual(loaded["services"][0]["group"], "Platform")  # sorted by group order
            self.assertFalse(P.Catalogue(root / "missing.json", root / "none").load()["generated"])


class _FakeTrino(BaseHTTPRequestHandler):
    """Answers the portal's statements from the shape of the SQL; records every statement it was sent."""

    def log_message(self, *args):
        pass

    def _reply(self, columns, rows):
        body = json.dumps({"columns": [{"name": n, "type": "varchar"} for n in columns], "data": rows}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        sql = self.rfile.read(int(self.headers["Content-Length"])).decode()
        self.server.seen.append((sql, self.headers.get("X-Trino-User")))
        if "$properties" in sql:
            rows = [["comment", "Revenue by day"], ["fabric.product", "gold.sales.revenue"], ["fabric.rows", "5"], ["fabric.lane", "dev"]] if '"revenue$' in sql else [["created-at", "x"]]
            self._reply(["key", "value"], rows)
        elif "$snapshots" in sql:
            self._reply(["_col0"], [["2026-12-02 13:32:01.523 UTC"]])
        elif "AS total" in sql:
            self._reply(["total", "n0", "d0", "lo0", "hi0", "n1", "d1"], [[5, 0, 5, "1", "5", 1, 3]])
        elif sql.startswith("SELECT * FROM"):
            self._reply(["id", "name"], [[1, "a"], [2, None]])
        elif "GROUP BY" in sql:
            self._reply(["s", "t", "c"], [["sales", "revenue", 2], ["shop", "orders", 2]])
        elif "count(*) FROM iceberg." in sql:
            self._reply(["_col0"], [[5]])
        elif "WHERE table_schema = " in sql:
            known = "'sales'" in sql and "'revenue'" in sql
            self._reply(["column_name", "data_type"], [["id", "bigint"], ["name", "varchar"]] if known else [])
        elif "information_schema.tables" in sql:
            self._reply(["s", "t"], [["information_schema", "tables"], ["shop", "orders"], ["sales", "revenue"]])
        else:
            self._reply(["x"], [])


class ServerTests(unittest.TestCase):
    def setUp(self):
        self.trino = HTTPServer(("127.0.0.1", 0), _FakeTrino)
        self.trino.seen = []
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        (root / "extra").mkdir()
        (root / "portal.json").write_text(json.dumps({"project": "t", "trinoPort": 8096, "services": [
            {"key": "airflow", "label": "Airflow", "group": "Orchestration", "url": "http://localhost:8097/", "login": {"user": "admin", "password": "s3cret"}},
            {"key": "trino", "label": "Trino", "group": "Platform", "url": "http://localhost:8096/ui/", "login": None, "note": "no password"},
            {"key": "notebook", "label": "Jupyter", "group": "Analytics", "url": "http://localhost:8284/lab?token=TOK123", "login": {"password": "TOK123"}}]}))
        (root / "index.html").write_text("<script nonce=\"{{NONCE}}\"></script>")
        self.portal = P.make_server("127.0.0.1", 0, root / "portal.json", root / "extra", f"http://127.0.0.1:{self.trino.server_port}", root / "index.html")
        for server in (self.trino, self.portal):
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        self.base = f"http://127.0.0.1:{self.portal.server_port}"

    def get(self, path, headers=None):
        request = urllib.request.Request(self.base + path, headers=headers or {})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), P._NoRedirect())
        try:
            with opener.open(request, timeout=10) as response:
                return response.status, dict(response.headers), response.read()
        except urllib.error.HTTPError as error:
            with error:
                return error.code, dict(error.headers), error.read()

    def test_secret_endpoint_guards(self):
        self.assertEqual(self.get("/api/secret/airflow")[0], 403)
        status, headers, body = self.get("/api/secret/airflow", {"X-Portal": "1"})
        self.assertEqual((status, json.loads(body)), (200, {"password": "s3cret"}))
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertFalse([name for name in headers if name.lower().startswith("access-control")])
        self.assertEqual(self.get("/api/secret/airflow", {"X-Portal": "1", "Host": "evil.example:8099"})[0], 403)
        self.assertEqual(self.get("/api/secret/airflow", {"X-Portal": "1", "Sec-Fetch-Site": "cross-site"})[0], 403)
        self.assertEqual(self.get("/api/secret/airflow", {"X-Portal": "0"})[0], 403)
        self.assertEqual(self.get("/api/secret/nobody", {"X-Portal": "1"})[0], 404)
        self.assertEqual(self.get("/api/secret/trino", {"X-Portal": "1"})[0], 404)  # a note, not a password

    def test_every_route_refuses_foreign_host_names(self):
        for path in ("/", "/api/services", "/api/products", "/api/table?schema=a&table=b", "/healthz", "/open/airflow"):
            self.assertEqual(self.get(path, {"Host": "rebind.example"})[0], 403, path)

    def test_services_payload_hides_secrets_and_reports_status(self):
        status, _, body = self.get("/api/services")
        self.assertEqual(status, 200)
        self.assertNotIn(b"s3cret", body)
        self.assertNotIn(b"TOK123", body)
        data = json.loads(body)
        self.assertEqual({item["key"]: item["health"]["status"] for item in data["services"]}, {"trino": "unknown", "airflow": "unknown", "notebook": "unknown"})
        self.assertEqual(self.get("/open/notebook")[0], 302)
        self.assertEqual(self.get("/open/notebook")[1]["Location"], "http://localhost:8284/lab?token=TOK123")

    def test_index_gets_a_fresh_nonce_and_csp(self):
        _, headers, body = self.get("/")
        nonce = re.search(r'nonce="([^"]+)"', body.decode()).group(1)
        self.assertIn(f"'nonce-{nonce}'", headers["Content-Security-Policy"])
        self.assertNotEqual(nonce, re.search(r'nonce="([^"]+)"', self.get("/")[2].decode()).group(1))

    def test_products_flag_data_products_and_list_plain_tables(self):
        status, _, body = self.get("/api/products")
        data = json.loads(body)
        self.assertEqual(status, 200)
        self.assertTrue(data["available"])
        self.assertEqual([(item["schema"], item["table"], item["isProduct"]) for item in data["items"]], [("sales", "revenue", True), ("shop", "orders", False)])
        product = data["items"][0]
        self.assertEqual((product["product"], product["lane"], product["rows"], product["columns"], product["description"]), ("gold.sales.revenue", "dev", 5, 2, "Revenue by day"))
        self.assertEqual(product["lastUpdated"], "2026-12-02T13:32:01.523Z")
        self.assertEqual(data["items"][1]["facts"], {})
        self.assertEqual({user for _, user in self.trino.seen}, {"portal"})

    def test_table_endpoint_validates_and_only_runs_selects(self):
        for query in ("schema=a;b&table=t", "schema=sales&table=" + "x" * 65, "schema=&table=t", 'schema=sales&table=revenue"--', "schema=sales&table=revenue&limit=x"):
            self.assertEqual(self.get("/api/table?" + query)[0], 400, query)
        self.assertEqual(self.trino.seen, [])  # nothing invalid ever reached Trino
        self.assertEqual(self.get("/api/table?schema=sales&table=missing")[0], 404)
        status, _, body = self.get("/api/table?schema=sales&table=revenue&limit=500")
        data = json.loads(body)
        self.assertEqual(status, 200)
        self.assertEqual(data["limit"], 200)
        self.assertEqual(data["rows"], [[1, "a"], [2, None]])
        self.assertEqual(data["profile"]["columns"]["id"]["max"], "5")
        self.assertIn('LIMIT 200', [sql for sql, _ in self.trino.seen if sql.startswith("SELECT * FROM")][-1])
        for sql, _ in self.trino.seen:
            self.assertTrue(sql.lstrip().upper().startswith("SELECT"), sql)

    def test_unreachable_trino_keeps_the_page_and_listing_alive(self):
        free = HTTPServer(("127.0.0.1", 0), _FakeTrino)
        port = free.server_port
        free.server_close()
        self.portal.portal.products.trino.base = f"http://127.0.0.1:{port}"
        self.portal.portal.trino.base = f"http://127.0.0.1:{port}"
        status, _, body = self.get("/api/products")
        data = json.loads(body)
        self.assertEqual((status, data["available"], data["items"]), (200, False, []))
        self.assertIn("unreachable", data["error"])
        self.assertEqual(self.get("/api/table?schema=sales&table=revenue")[0], 503)
        self.assertEqual(self.get("/")[0], 200)

    def test_read_only_methods_and_unknown_paths(self):
        request = urllib.request.Request(self.base + "/api/table", data=b"drop table x", method="POST")
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5)
        caught.exception.close()
        self.assertEqual(caught.exception.code, 405)
        self.assertEqual(self.get("/nope")[0], 404)


class _FakeUnity(BaseHTTPRequestHandler):
    """A Unity Catalog REST stand-in: one catalog, two schemas, paged tables; the mode decides how it misbehaves."""

    def log_message(self, *args):
        pass

    def _reply(self, payload, status=200, raw=None):
        body = raw if raw is not None else json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.server.seen.append(self.path)
        if self.server.mode == "malformed":
            return self._reply(None, raw=b"<html>not json")
        if self.server.mode == "http500":
            return self._reply({"error": "boom"}, status=500)
        path, _, query = self.path.partition("?")
        params = dict(item.split("=", 1) for item in query.split("&") if "=" in item)
        if path.endswith("/catalogs"):
            self._reply({"catalogs": [{"name": "workspace", "created_at": 1796244465966}]})
        elif path.endswith("/schemas"):
            self._reply({"schemas": [{"name": "default", "catalog_name": "workspace"}, {"name": "demo", "catalog_name": "workspace"}]})
        elif path.endswith("/tables") and params.get("schema_name") == "demo":
            if params.get("page_token") == "p2":
                self._reply({"tables": [{"name": "bare", "catalog_name": "workspace", "schema_name": "demo", "table_type": "EXTERNAL", "data_source_format": "DELTA"}]})
            else:
                self._reply({"tables": [{"name": "numbers", "catalog_name": "workspace", "schema_name": "demo", "table_type": "MANAGED", "data_source_format": "DELTA",
                                         "storage_location": "file:///var/lib/unitycatalog/data/numbers", "created_at": 1796244465966, "updated_at": 1796244475966,
                                         "comment": "five rows", "properties": {"delta.minReaderVersion": 1},
                                         "columns": [{"name": "id", "type_text": "bigint", "nullable": False}, {"name": "label", "type_text": "string", "nullable": True}]},
                                        "garbage", {"no_name": True}],
                             "next_page_token": "p2"})
        elif path.endswith("/tables"):
            self._reply({"tables": []})
        elif "/tables/workspace.demo.bare" in path:
            self._reply({"name": "bare", "catalog_name": "workspace", "schema_name": "demo", "table_type": "EXTERNAL", "data_source_format": "DELTA",
                         "columns": [{"name": "x", "type_text": "int", "nullable": True}]})
        else:
            self._reply({}, status=404)


class DeltaTests(unittest.TestCase):
    def start(self, mode="ok", services=None):
        self.unity = HTTPServer(("127.0.0.1", 0), _FakeUnity)
        self.unity.seen, self.unity.mode = [], mode
        threading.Thread(target=self.unity.serve_forever, daemon=True).start()
        self.addCleanup(self.unity.server_close)
        self.addCleanup(self.unity.shutdown)
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        (root / "extra").mkdir()
        listed = [{"key": "trino", "label": "Trino", "group": "Platform"}] + services if services is not None else [{"key": "trino", "label": "Trino", "group": "Platform"},
                                                                                                                   {"key": "unitycatalog", "label": "Unity Catalog", "group": "Databricks compatibility"}]
        (root / "portal.json").write_text(json.dumps({"project": "t", "services": listed}))
        (root / "index.html").write_text("x")
        self.portal = P.make_server("127.0.0.1", 0, root / "portal.json", root / "extra", "http://127.0.0.1:1", root / "index.html",
                                    unity_base=f"http://127.0.0.1:{self.unity.server_port}/api/2.1/unity-catalog")
        threading.Thread(target=self.portal.serve_forever, daemon=True).start()
        self.addCleanup(self.portal.server_close)
        self.addCleanup(self.portal.shutdown)

    def delta(self):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"http://127.0.0.1:{self.portal.server_port}/api/delta", timeout=10) as response:
            return response.status, json.loads(response.read())

    def test_happy_path_lists_tables_with_metadata_and_follows_pages(self):
        self.start()
        status, data = self.delta()
        self.assertEqual((status, data["state"], data["message"]), (200, "ok", None))
        self.assertEqual(data["catalogs"], [{"name": "workspace", "schemas": ["default", "demo"]}])
        self.assertEqual([table["fullName"] for table in data["tables"]], ["workspace.demo.bare", "workspace.demo.numbers"])
        numbers = data["tables"][1]
        self.assertEqual((numbers["tableType"], numbers["format"], numbers["location"], numbers["comment"]), ("MANAGED", "DELTA", "file:///var/lib/unitycatalog/data/numbers", "five rows"))
        self.assertEqual(numbers["columns"], [{"name": "id", "type": "bigint", "nullable": False}, {"name": "label", "type": "string", "nullable": True}])
        self.assertEqual(numbers["properties"], {"delta.minReaderVersion": "1"})  # values are shown as text
        self.assertTrue(numbers["createdAt"].endswith("Z") and numbers["updatedAt"] > numbers["createdAt"])
        self.assertEqual(data["tables"][0]["columns"], [{"name": "x", "type": "int", "nullable": True}])  # filled in from the table call
        self.assertTrue(all(path.startswith("/api/2.1/unity-catalog/") for path in self.unity.seen))
        before = len(self.unity.seen)
        self.delta()
        self.assertEqual(len(self.unity.seen), before)  # cached

    def test_unreachable_unity_catalog_is_one_plain_line(self):
        self.start()
        self.unity.shutdown()
        self.unity.server_close()
        status, data = self.delta()
        self.assertEqual((status, data["state"], data["tables"]), (200, "unreachable", []))
        self.assertIn("Unity Catalog is unreachable", data["message"])

    def test_extension_off_is_reported_without_calling_unity_catalog(self):
        self.start(services=[])
        status, data = self.delta()
        self.assertEqual((status, data["state"], data["tables"]), (200, "off", []))
        self.assertIn("databricks extension is off", data["message"])
        self.assertEqual(self.unity.seen, [])

    def test_malformed_and_failing_answers_are_reported(self):
        self.start("malformed")
        data = self.delta()[1]
        self.assertEqual(data["state"], "error")
        self.assertIn("not valid JSON", data["message"])
        self.assertEqual(data["tables"], [])
        self.unity.mode = "http500"
        self.portal.portal.unity._cached = None
        data = self.delta()[1]
        self.assertEqual(data["state"], "error")
        self.assertIn("HTTP 500", data["message"])

    def test_table_entries_without_usable_names_are_dropped_and_times_are_safe(self):
        self.assertIsNone(P.uc_table("x"))
        self.assertIsNone(P.uc_table({"name": 5}))
        table = P.uc_table({"name": "t", "catalog_name": "c", "schema_name": "s", "created_at": "bad", "columns": "oops", "properties": None})
        self.assertEqual((table["fullName"], table["createdAt"], table["columns"], table["properties"]), ("c.s.t", None, [], {}))
        self.assertIsNone(P.ms_to_iso(10 ** 30))
        self.assertIsNone(P.ms_to_iso(True))


class PortalWiringTests(unittest.TestCase):
    """The launcher side: ports, service entries, the generated catalogue and the compose service."""

    def sandbox(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / "trino").mkdir()
        (root / "trino" / "jvm.config").write_text("-server\n-Xmx2G\n")
        (root / "pattern.yaml").write_text("version: 1\npattern: local-lakehouse\npreset: small\nprofiles: [analytics, streaming, notebook]\n")
        for patch in (mock.patch.object(L, "ROOT", root), mock.patch.object(L, "PATTERN_FILE", root / "pattern.yaml"),
                      mock.patch.object(L, "GENERATED", root / ".pattern"), mock.patch.object(L, "ENV_FILE", root / ".env")):
            patch.start()
            self.addCleanup(patch.stop)
        return root

    def load(self, root, extensions=""):
        (root / ".env").write_text("MINIO_ROOT_PASSWORD=minioPW123\nAIRFLOW_ADMIN_PASSWORD=airflowPW123\nSUPERSET_ADMIN_PASSWORD=supersetPW123\nNOTEBOOK_TOKEN=nbToken123\nHOST_PORTAL_PORT=8777\n")
        with mock.patch.dict("os.environ", {"LAKEHOUSE_EXTENSIONS": extensions}):
            for name in ("COMPOSE_PROFILES", "HOST_PORTAL_PORT"):
                L.os.environ.pop(name, None)
            return L.Stack.load(auto_init=False)

    @unittest.skipUnless(HAVE_YAML, "PyYAML is needed to render the pattern")
    def test_portal_has_a_port_a_service_and_a_label(self):
        root = self.sandbox()
        stack = self.load(root)
        self.assertEqual(stack.port("portal"), 8777)
        self.assertIn("portal", [service.key for service in stack.active_services()])
        self.assertEqual(L.PORT_LABELS["portal"], "Portal")

    @unittest.skipUnless(HAVE_YAML, "PyYAML is needed to render the pattern")
    def test_catalogue_is_regenerated_on_load_with_groups_probes_and_logins(self):
        root = self.sandbox()
        stack = self.load(root)
        target = root / ".pattern" / "portal.json"
        if hasattr(L.os, "getuid"):
            self.assertEqual(target.stat().st_mode & 0o077, 0)  # it holds the generated logins
        target.write_text("stale")
        stack = self.load(root)
        document = json.loads(target.read_text())
        by_key = {item["key"]: item for item in document["services"]}
        self.assertNotIn("portal", by_key)
        self.assertEqual(document["trinoPort"], stack.port("trino"))
        groups = {key: item["group"] for key, item in by_key.items()}
        self.assertEqual(groups["trino"], "Platform")
        self.assertEqual(groups["iceberg-rest"], "Platform")
        self.assertEqual(groups["minio"], "Platform")
        self.assertEqual(groups["airflow"], "Orchestration")
        self.assertEqual({groups["superset"], groups["notebook"]}, {"Analytics"})
        self.assertEqual({groups["console"], groups["flink"], groups["registry"]}, {"Streaming"})
        self.assertEqual(by_key["trino"]["internalProbe"], "http://trino:8080/v1/info")
        self.assertEqual(by_key["airflow"]["login"], {"user": "admin", "password": "airflowPW123"})
        self.assertEqual(by_key["notebook"]["url"], f"http://localhost:{stack.port('notebook')}/lab?token=nbToken123")
        self.assertEqual(by_key["notebook"]["login"]["secretLabel"], "Token")
        self.assertTrue(by_key["trino"]["note"])
        for key in ("trino", "minio", "console"):
            self.assertIn(str(stack.port("trino") if key == "trino" else stack.port("minio_api") if key == "minio" else stack.port("kafka")), by_key[key]["connection"])
        self.assertNotIn("minioPW123", json.dumps([item.get("connection") for item in document["services"]]))
        for item in document["services"]:
            self.assertTrue(item["internalProbe"].startswith("http://"), item["key"])
            self.assertTrue(item["probeUrl"].startswith("http://127.0.0.1:") or not item["probeUrl"], item["key"])

    @unittest.skipUnless(HAVE_YAML, "PyYAML is needed to render the pattern")
    def test_extension_services_form_their_own_group(self):
        root = self.sandbox()
        document = json.loads(json.dumps(L.portal_catalogue(self.load(root, "reference"))))
        self.assertEqual({item["key"]: item["group"] for item in document["services"]}["showcase"], "Extensions")

    def test_compose_service_is_hardened_loopback_only_and_mounts_the_catalogue(self):
        text = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        block = text[text.index("\n  portal:\n"):]
        block = block[:block.index("\n\n")]
        for expected in ("image: python:3.12-slim", "read_only: true", "- /tmp", "cap_drop: [ALL]", 'no-new-privileges:true', "mem_limit: 128m", "logging: *stack-logging",
                         "restart: unless-stopped", "healthcheck:", '"127.0.0.1:${HOST_PORTAL_PORT:-8099}:8080"', "./portal:/app:ro",
                         "./.pattern/portal.json:/etc/portal/catalogue.json:ro", "./portal.d:/etc/portal/extra:ro"):
            self.assertIn(expected, block)
        self.assertNotIn("depends_on", block)  # the page must load while Trino is down
        self.assertTrue((ROOT / "portal.d" / ".gitkeep").is_file())
        self.assertIn("portal.d/*.json", (ROOT / ".gitignore").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
