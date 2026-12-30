#!/usr/bin/env bash
# Run the integration suite in every configuration and keep the verbose output
# as evidence for docs/SECURITY.md. Needs root (jailer) and the quick start.
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p docs/evidence
status=0
run() {
  local name="$1"; shift
  local out="docs/evidence/kvm-tests-$name.txt"
  {
    echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ)  $(uname -r)  $*"
    env "$@" BURROW_KVM=1 go test -count=1 -timeout 20m -v ./test/kvm/ 2>&1
  } > "$out"
  if grep -q '^FAIL' "$out"; then status=1; fi
  echo "$name: $(grep -c '^--- PASS' "$out") passed, $(grep -c '^--- FAIL' "$out") failed, $(grep -c '^--- SKIP' "$out") skipped"
}
run default          BURROW_RESTORE=uffd
run file-backend     BURROW_RESTORE=file
run jailer           BURROW_JAILER=1 BURROW_RESTORE=uffd
run jailer-file      BURROW_JAILER=1 BURROW_RESTORE=file
{
  echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ)  go test -race -count=1 ./..."
  go test -race -count=1 -v ./internal/... 2>&1 | grep -E '^(=== RUN|--- |ok|FAIL|PASS)'
} > docs/evidence/unit-tests.txt
echo "unit: $(grep -c '^--- PASS' docs/evidence/unit-tests.txt) passed, $(grep -c '^--- FAIL' docs/evidence/unit-tests.txt) failed"
exit $status
