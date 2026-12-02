#!/bin/sh
# Creates the catalog the Databricks overlays use (`workspace`) with a storage root, so managed Delta tables work,
# and a `default` schema as Databricks has. Safe to run on every start.
set -eu
UC="${UC_URL:-http://unitycatalog:8080}/api/2.1/unity-catalog"
CATALOG="${UC_CATALOG:-workspace}"
ROOT="file:///var/lib/unitycatalog/data/managed/${CATALOG}"

ensure() { # ensure <GET path> <POST path> <json body>
  if curl -fs -o /dev/null "$UC/$1"; then return 0; fi
  curl -fsS -o /dev/null -X POST "$UC/$2" -H 'Content-Type: application/json' -d "$3"
}

ensure "catalogs/${CATALOG}" catalogs "{\"name\":\"${CATALOG}\",\"comment\":\"Local stand-in for the Databricks workspace catalog\",\"storage_root\":\"${ROOT}\"}"
ensure "schemas/${CATALOG}.default" schemas "{\"name\":\"default\",\"catalog_name\":\"${CATALOG}\"}"
echo "Unity Catalog ready: ${CATALOG}.default (managed tables under ${ROOT})"
