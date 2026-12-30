#!/usr/bin/env bash
# Record the demo session several times and keep the median run (by how much
# faster the fork path was than the no-fork control), so the published
# recording is neither the luckiest nor the unluckiest. Every run's two headline timings are stored in the recording
# under "selection" and shown on the demo page.
# Usage: scripts/record-demo.sh [runs=7]   (needs root, like `burrow demo`)
set -euo pipefail
cd "$(dirname "$0")/.."
runs="${1:-7}"
burrow="${BURROW_BIN:-${BURROW_HOME:-$HOME/.burrow}/bin/burrow}"
[ -x "$burrow" ] || burrow=bin/burrow
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
for i in $(seq 1 "$runs"); do
  "$burrow" demo -record "$tmp/$i.json" 2>&1 | grep -E '^setup took' || { echo "run $i failed" >&2; exit 1; }
done
python3 - "$tmp" "$runs" <<'PY'
import json, sys
tmp, n = sys.argv[1], int(sys.argv[2])
recs = []
for i in range(1, n + 1):
    d = json.load(open(f"{tmp}/{i}.json"))
    b = next(e for e in d["events"] if e["type"] == "baseline")["data"]
    kept = next((e for e in d["events"] if e["type"] == "verdict"), None)
    recs.append((b["fork_path_ms"], b["baseline_ms"], i, d))
recs.sort(key=lambda r: r[1] / r[0])
fork, base, i, chosen = recs[(len(recs) - 1) // 2]
chosen["selection"] = {
    "rule": "median of %d consecutive recordings, ordered by control time / fork path time" % n,
    "chosen_run": i,
    "runs": [{"run": r[2], "fork_path_ms": round(r[0], 1), "baseline_ms": round(r[1], 1)} for r in sorted(recs, key=lambda r: r[2])],
    "fork_faster_in": sum(1 for r in recs if r[0] < r[1]),
}
json.dump(chosen, open("demo/session.json", "w"), indent=1)
print(json.dumps(chosen["selection"], indent=1))
PY
scripts/build-demo-data.sh
