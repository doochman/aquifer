#!/usr/bin/env python3
"""Write a jars.lock for the Databricks-compatible images: one `<sha256>  <maven path>` line per jar.

The Dockerfiles download each path from Maven Central and refuse a jar whose SHA-256 differs from the lock, so a
rebuild gives the same bytes or fails. A maintainer runs this when a version is bumped; a build never does.

    lock_jars.py PATHS_FILE LOCK_FILE

PATHS_FILE has one Maven path per line, for example org/slf4j/slf4j-api/2.0.17/slf4j-api-2.0.17.jar. Every jar is
fetched from Maven Central itself (not a mirror) and checked against the .sha1 file Central publishes before its
SHA-256 is recorded.
"""
from __future__ import annotations

import hashlib
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

CENTRAL = "https://repo1.maven.org/maven2"


def fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as response:  # noqa: S310 - fixed https host
        return response.read()


def lock_line(path: str) -> str:
    body = fetch(f"{CENTRAL}/{path}")
    published = fetch(f"{CENTRAL}/{path}.sha1").decode().split()[0]
    if hashlib.sha1(body).hexdigest() != published:  # noqa: S324 - verifying Maven's own SHA-1 file
        raise SystemExit(f"{path}: SHA-1 differs from the one Maven Central publishes")
    return f"{hashlib.sha256(body).hexdigest()}  {path}"


def main(argv: list) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    paths = sorted({line.strip() for line in Path(argv[1]).read_text().splitlines() if line.strip() and not line.startswith("#")})
    with ThreadPoolExecutor(max_workers=8) as pool:
        lines = list(pool.map(lock_line, paths))
    Path(argv[2]).write_text("\n".join(lines) + "\n")
    print(f"locked {len(lines)} jars in {argv[2]}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
