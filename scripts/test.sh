#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 0 ]]; then
  printf 'Usage: bash scripts/test.sh\n' >&2
  exit 2
fi
for tool in javac java mktemp; do
  command -v "$tool" >/dev/null || { printf 'Missing %s\n' "$tool" >&2; exit 1; }
done

cd "$(dirname "$0")/.."
release=$(<.java-version)
compiler=$(javac -version)
[[ $compiler == "javac $release" || $compiler == "javac $release."* ]] || {
  printf 'Use JDK %s (found %s)\n' "$release" "$compiler" >&2
  exit 1
}
printf '%s\n' "$compiler"
classes=$(mktemp -d "${TMPDIR:-/tmp}/GeeAgentTelemetry.XXXXXXXX")
trap 'rm -rf -- "$classes"' EXIT

javac --source "$release" --target "$release" -encoding UTF-8 -Xlint:all -Werror -d "$classes" \
  src/main/java/com/projectgee/telemetry/*.java \
  src/test/java/com/projectgee/telemetry/*.java
java -ea -cp "$classes" com.projectgee.telemetry.AttemptMetricsTest
