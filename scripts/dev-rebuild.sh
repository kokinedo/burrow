#!/usr/bin/env bash
# Rebuild the agent, the rootfs and the CLI into $BURROW_HOME (developer loop).
set -euo pipefail
cd "$(dirname "$0")/.."
BURROW_HOME="${BURROW_HOME:-$HOME/.burrow}"
mkdir -p "$BURROW_HOME/bin"
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "$BURROW_HOME/bin/burrow-agent" ./cmd/burrow-agent
scripts/build-rootfs.sh "$BURROW_HOME/bin/burrow-agent"
if [ -d cmd/burrow ] && ls cmd/burrow/*.go >/dev/null 2>&1; then
  go build -trimpath -o "$BURROW_HOME/bin/burrow" ./cmd/burrow
fi
