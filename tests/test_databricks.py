"""Tests for the Databricks-compatible extension that need no Docker: the jar locks and the compose contract."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK_LINE = re.compile(r"^[0-9a-f]{64}  [A-Za-z0-9_.\-]+(/[A-Za-z0-9_.\-]+)+\.jar$")


def lock_paths(name: str) -> list:
    lines = [line for line in (ROOT / name / "jars.lock").read_text().splitlines() if line.strip()]
    for line in lines:
        assert LOCK_LINE.match(line), f"{name}/jars.lock: malformed line {line!r}"
    return [line.split("  ", 1)[1] for line in lines]


class JarLockTests(unittest.TestCase):
    def test_locks_are_well_formed_and_free_of_duplicates(self) -> None:
        for name in ("spark", "unitycatalog"):
            paths = lock_paths(name)
            self.assertEqual(len(paths), len(set(paths)), name)
            names = [path.rsplit("/", 1)[1] for path in paths]
            self.assertEqual(len(names), len(set(names)), f"{name}: two jars share a file name, so one would overwrite the other")

    def test_spark_image_never_carries_two_versions_of_one_library(self) -> None:
        # Two copies of the Unity Catalog client made the connector fail with NoSuchFieldError at run time.
        artifacts = {}
        for path in lock_paths("spark"):
            group_and_artifact = path.rsplit("/", 2)[0]
            artifacts.setdefault(group_and_artifact, []).append(path)
        self.assertEqual({key: value for key, value in artifacts.items() if len(value) > 1}, {})

    def test_the_server_and_the_connector_are_the_same_release(self) -> None:
        server = [path for path in lock_paths("unitycatalog") if "/unitycatalog-server/" in path]
        connector = [path for path in lock_paths("spark") if "/unitycatalog-spark_" in path]
        self.assertEqual(len(server), 1)
        self.assertEqual(len(connector), 1)
        self.assertEqual(server[0].split("/")[-2], connector[0].split("/")[-2])


class ComposeContractTests(unittest.TestCase):
    text = (ROOT / "compose.databricks.yaml").read_text()

    def test_every_published_port_is_loopback_only(self) -> None:
        ports = re.findall(r'^\s+- "([^"]+:\d+)"\s*$', self.text, re.MULTILINE)
        self.assertGreaterEqual(len(ports), 3)
        for port in ports:
            self.assertTrue(port.startswith("127.0.0.1:"), port)

    def test_long_running_services_are_bounded_and_dropped_of_capabilities(self) -> None:
        for service in ("unitycatalog", "spark-connect"):
            block = re.search(rf"^  {service}:\n(.*?)(?=^  \S|\Z)", self.text, re.MULTILINE | re.DOTALL).group(1)
            for needle in ("mem_limit:", "cap_drop: [ALL]", "no-new-privileges:true", "healthcheck:"):
                self.assertIn(needle, block, f"{service} lacks {needle}")


if __name__ == "__main__":
    unittest.main()
