// Package harness is a small agent loop that uses burrow the way a coding
// agent would: write code, run it in a sandbox, read the failure, fork the
// sandbox, try several fixes in parallel from the same live state, and keep
// the one whose tests pass.
package harness

// Task is a unit of work for the agent.
type Task struct {
	Title  string `json:"title"`
	Prompt string `json:"prompt"`
	// Setup runs once in the sandbox's Python session. It stands for
	// whatever is expensive to get back to: loaded data, a warmed cache.
	Setup string `json:"setup"`
	// Tests defines check(fn), which raises unless fn is correct.
	Tests string `json:"tests"`
	// Entry is the function the agent must define.
	Entry string `json:"entry"`
}

// Candidate is one proposed piece of code.
type Candidate struct {
	Name      string `json:"name"`
	Rationale string `json:"rationale"`
	Code      string `json:"code"`
}

// Provider is the "model" side of the agent.
type Provider interface {
	Name() string
	// FirstAttempt returns the initial solution.
	FirstAttempt(t Task) (Candidate, error)
	// Fixes returns n alternative fixes given the failing attempt and
	// what the sandbox printed.
	Fixes(t Task, failed Candidate, output string, n int) ([]Candidate, error)
}

// LatencyTask is the built-in demo task.
var LatencyTask = Task{
	Title:  "p95 latency per endpoint",
	Prompt: "An access log has been parsed into the Python session as `rows`, a list of (endpoint, latency) string pairs. Write p95_by_endpoint(rows) returning {endpoint: p95 latency in ms} using the nearest-rank method. The log is raw: some latency fields are not numbers.",
	Entry:  "p95_by_endpoint",
	Setup: `import random, re, time
from datetime import datetime, timedelta
_t0 = time.time()
_rng = random.Random(20240607)
ENDPOINTS = ["/checkout", "/search", "/login", "/api/items", "/api/cart"]
_LINE = re.compile(r"^(\S+) (GET|POST) (\S+) (\d{3}) rt=(\S*)$")
_start = datetime(2024, 6, 7)

def _raw_lines(n):
    # Stands in for reading a large access log off disk.
    for i in range(n):
        r = _rng.random()
        if r < 0.004:
            rt = ""                   # field dropped by the proxy
        elif r < 0.007:
            rt = "timeout"            # upstream never answered
        else:
            rt = "%.1f" % _rng.lognormvariate(4.0 + 0.2 * (i % 5), 0.6)
        ts = (_start + timedelta(milliseconds=37 * i)).strftime("%Y-%m-%dT%H:%M:%S.%f")
        yield f"{ts} GET {ENDPOINTS[i % 5]} 200 rt={rt}"

rows, by_endpoint, first_seen = [], {}, {}
for line in _raw_lines(150_000):
    ts, method, endpoint, status, rt = _LINE.match(line).groups()
    when = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%f")
    first_seen.setdefault(endpoint, when)
    rows.append((endpoint, rt))
    by_endpoint.setdefault(endpoint, []).append(rt)
print(f"parsed {len(rows):,} access log lines for {len(by_endpoint)} endpoints in {time.time() - _t0:.2f}s")
`,
	Tests: `import math

def _nearest_rank_p95(values):
    values = sorted(values)
    return values[math.ceil(0.95 * len(values)) - 1]

def check(fn):
    # A fixture small enough to verify by hand: 1.0 .. 100.0 plus junk.
    fixture = [("/a", str(float(i))) for i in range(1, 101)]
    fixture += [("/a", "")] * 3 + [("/a", "timeout")] * 17
    got = fn(fixture)
    assert got == {"/a": 95.0}, f"fixture: expected {{'/a': 95.0}}, got {got}"
    # The real log that is already in memory.
    got = fn(rows)
    assert sorted(got) == sorted(ENDPOINTS), f"endpoints: {sorted(got)}"
    for ep in ENDPOINTS:
        want = _nearest_rank_p95(float(l) for l in by_endpoint[ep] if l not in ("", "timeout"))
        assert got[ep] == want, f"{ep}: expected p95 {want}, got {got[ep]}"
    print("PASS  " + "  ".join(f"{ep}={got[ep]:.1f}ms" for ep in ENDPOINTS))
print("tests defined: check(fn)")
`,
}

// Scripted is a deterministic provider: no model, no API key. Its candidates
// are fixed text. What happens to them in the sandbox is not scripted.
type Scripted struct{}

func (Scripted) Name() string { return "scripted (deterministic, no LLM)" }

func (Scripted) FirstAttempt(Task) (Candidate, error) {
	return Candidate{
		Name:      "first attempt",
		Rationale: "Group latencies by endpoint, sort, take the value 95% of the way in.",
		Code: `def p95_by_endpoint(rows):
    groups = {}
    for endpoint, latency in rows:
        groups.setdefault(endpoint, []).append(float(latency))
    return {ep: sorted(v)[int(len(v) * 0.95)] for ep, v in groups.items()}
`,
	}, nil
}

func (Scripted) Fixes(_ Task, _ Candidate, _ string, n int) ([]Candidate, error) {
	all := []Candidate{
		{
			Name:      "A: skip blank fields",
			Rationale: "The traceback shows float('') failing. Skip empty strings.",
			Code: `def p95_by_endpoint(rows):
    groups = {}
    for endpoint, latency in rows:
        if latency == "":
            continue
        groups.setdefault(endpoint, []).append(float(latency))
    return {ep: sorted(v)[int(len(v) * 0.95)] for ep, v in groups.items()}
`,
		},
		{
			Name:      "B: coerce bad values to 0",
			Rationale: "Be tolerant: anything that does not parse counts as 0.0 ms.",
			Code: `def p95_by_endpoint(rows):
    groups = {}
    for endpoint, latency in rows:
        try:
            value = float(latency)
        except ValueError:
            value = 0.0
        groups.setdefault(endpoint, []).append(value)
    return {ep: sorted(v)[int(len(v) * 0.95)] for ep, v in groups.items()}
`,
		},
		{
			Name:      "C: drop unparseable rows, nearest-rank index",
			Rationale: "A row without a latency is not a sample. Drop it, and use ceil(0.95 n) - 1, which is what nearest-rank means.",
			Code: `import math

def p95_by_endpoint(rows):
    groups = {}
    for endpoint, latency in rows:
        try:
            groups.setdefault(endpoint, []).append(float(latency))
        except ValueError:
            continue
    return {ep: sorted(v)[math.ceil(0.95 * len(v)) - 1] for ep, v in groups.items()}
`,
		},
	}
	if n < len(all) {
		all = all[:n]
	}
	return all, nil
}
