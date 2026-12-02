#!/bin/sh
# The server reads etc/conf relative to its working directory (/opt/uc).
exec java -Xmx512m -XX:+ExitOnOutOfMemoryError -cp "/opt/uc/lib/*" io.unitycatalog.server.UnityCatalogServer --port 8080
