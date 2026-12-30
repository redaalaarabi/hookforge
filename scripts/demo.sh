#!/usr/bin/env bash
# One command: scripts/demo.sh
# Starts an embedded PostgreSQL 18, hookforge, a flaky receiver and the dashboard at http://127.0.0.1:3000.
# Needs Java 25, Maven and Node 24. No Docker. Stop with Ctrl+C.
set -euo pipefail
cd "$(dirname "$0")/.."
MVN="${MVN:-mvn}"
$MVN -q -B -DskipTests install
CP_FILE="$(mktemp)"
$MVN -q -B -pl server dependency:build-classpath -Dmdep.outputFile="$CP_FILE" -Dmdep.includeScope=test
CP="server/target/test-classes:server/target/classes:$(cat "$CP_FILE")"
${JAVA_CMD:-java} -cp "$CP" io.hookforge.server.DemoMain > /tmp/hookforge-demo.log 2>&1 &
BACK=$!
trap 'kill $BACK 2>/dev/null || true' EXIT
for _ in $(seq 1 120); do grep -q "demo running" /tmp/hookforge-demo.log 2>/dev/null && break; sleep 1; done
cd dashboard
npm ci --no-audit --no-fund
npm run build
echo "Dashboard: http://127.0.0.1:3000 (endpoint 'demo'; backend log: /tmp/hookforge-demo.log)"
HOOKFORGE_API_URL=http://127.0.0.1:18080 HOOKFORGE_ADMIN_TOKEN=demo-token npm start -- -H 127.0.0.1
