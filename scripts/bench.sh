#!/usr/bin/env bash
# Usage: scripts/bench.sh <scenario|all> [runs]   Writes results/<scenario>-run<N>.json
# Where the shell runs as root, set MVN=scripts/mvn-local.sh and JAVA_CMD="unshare -U --map-user=1000 --map-group=1000 <java>".
set -euo pipefail
cd "$(dirname "$0")/.."
MVN="${MVN:-mvn}"
SCENARIOS="process-kill detection-time out-of-order-commit hung-endpoint ordering-modes long-snapshot replay-live"
WHICH="${1:-all}"
RUNS="${2:-3}"
[ "$WHICH" = all ] && WHICH="$SCENARIOS"
$MVN -q -B -DskipTests install
CP_FILE="$(mktemp)"
$MVN -q -B -pl server dependency:build-classpath -Dmdep.outputFile="$CP_FILE" -Dmdep.includeScope=test
CP="server/target/test-classes:server/target/classes:$(cat "$CP_FILE")"
for s in $WHICH; do
  for r in $(seq 1 "$RUNS"); do
    echo "== $s run $r"
    ${JAVA_CMD:-java} ${JAVA_OPTS:-} -Dresults.dir=results -cp "$CP" io.hookforge.server.bench.Bench "$s" "$r" 2>&1 | grep -v "INFO\|WARN\|^\s*$" | tail -5
  done
done
