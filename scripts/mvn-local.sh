#!/usr/bin/env bash
# Local helper for sandboxes where the shell is root. PostgreSQL refuses to run as root,
# so run Maven inside a user namespace that maps to a non-root uid. CI does not need this.
set -euo pipefail
JAVA_HOME="${JAVA_HOME:-$(mvn -v | sed -n 's/^Java version.*runtime: //p; s/^.*runtime: //p' | head -1)}"
MAVEN_HOME="$(mvn -v | sed -n 's/^Maven home: //p')"
mkdir -p /tmp/h
M2="${MVN_LOCAL_REPO:-/tmp/m2}"
exec unshare -U --map-user=1000 --map-group=1000 env HOME=/tmp/h JAVA_HOME="$JAVA_HOME" "$MAVEN_HOME/bin/mvn" -B -Dmaven.repo.local="$M2" "$@"
