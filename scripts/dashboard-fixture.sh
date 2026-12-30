#!/usr/bin/env bash
# Starts the API with fixed data on :18080 for the Playwright tests.
# MVN can be set to scripts/mvn-local.sh where the shell runs as root and PostgreSQL refuses to start.
set -euo pipefail
cd "$(dirname "$0")/.."
MVN="${MVN:-mvn}"
$MVN -q -B -DskipTests install
CP_FILE="$(mktemp)"
$MVN -q -B -pl server dependency:build-classpath -Dmdep.outputFile="$CP_FILE" -Dmdep.includeScope=test
CP="server/target/test-classes:server/target/classes:$(cat "$CP_FILE")"
if [ -n "${JAVA_CMD:-}" ]; then exec $JAVA_CMD -cp "$CP" io.hookforge.server.DashboardFixture; fi
exec java -cp "$CP" io.hookforge.server.DashboardFixture
