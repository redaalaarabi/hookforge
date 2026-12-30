#!/usr/bin/env bash
# Usage: scripts/bench.sh <scenario|all> [runs] [first-run]   Writes results/<scenario>-run<N>.json
# Each result file records the commit it was measured at, so the code must be committed first.
# Where the shell runs as root, set MVN=scripts/mvn-local.sh and JAVA_CMD="unshare -U --map-user=1000 --map-group=1000 <java>".
set -euo pipefail
cd "$(dirname "$0")/.."
MVN="${MVN:-mvn}"
SCENARIOS="process-kill commit-relay-crash drop-final-n detection-time out-of-order-commit hung-endpoint ordering-modes long-snapshot replay-live"
WHICH="${1:-all}"
RUNS="${2:-3}"
FIRST="${3:-1}"
[ "$WHICH" = all ] && WHICH="$SCENARIOS"
DIRTY="$(git status --porcelain -- . ':(exclude)results' ':(exclude)README.md')"
if [ -n "$DIRTY" ]; then
  printf 'Uncommitted changes, so results could not be tied to a commit:\n%s\n' "$DIRTY" >&2
  exit 1
fi
COMMIT="$(git rev-parse HEAD)"
$MVN -q -B -DskipTests install
CP_FILE="$(mktemp)"
$MVN -q -B -pl server dependency:build-classpath -Dmdep.outputFile="$CP_FILE" -Dmdep.includeScope=test
CP="server/target/test-classes:server/target/classes:$(cat "$CP_FILE")"
for s in $WHICH; do
  for r in $(seq "$FIRST" "$RUNS"); do
    echo "== $s run $r"
    ${JAVA_CMD:-java} ${JAVA_OPTS:-} -Dresults.dir=results -Dbench.commit="$COMMIT" -cp "$CP" io.hookforge.server.bench.Bench "$s" "$r" 2>&1 | grep -v "INFO\|WARN\|^\s*$" | tail -5
  done
done
