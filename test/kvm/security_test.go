//go:build linux

package kvm

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kokinedo/burrow/internal/sandbox"
)

// onAgent builds a guest shell command that signals the agent's server
// process (every burrow-agent process except init, PID 1).
func onAgent(sig string) string {
	return "for p in $(pidof burrow-agent); do [ $p = 1 ] || kill -" + sig + " $p; done"
}

// Security property: the guest has no network. No device is attached, so this
// is not a firewall rule that could be misconfigured.
func TestNoNetwork(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	if got := strings.Fields(e.sh(sb.ID, "ls /sys/class/net").out); len(got) != 1 || got[0] != "lo" {
		t.Errorf("guest network interfaces = %v, want only lo", got)
	}
	r := e.exec(sb.ID, 20*time.Second, "python3", "-c", `
import socket
for target in [("1.1.1.1", 443), ("8.8.8.8", 53), ("169.254.169.254", 80), ("10.0.2.2", 8103)]:
    s = socket.socket(); s.settimeout(3)
    try:
        s.connect(target); print(target, "CONNECTED")
    except OSError as err:
        print(target, "blocked:", err.strerror or err)
try:
    socket.getaddrinfo("example.com", 80); print("dns RESOLVED")
except OSError as err:
    print("dns blocked")
`)
	t.Logf("network probe from inside the guest:\n%s", r.out)
	if strings.Contains(r.out, "CONNECTED") || strings.Contains(r.out, "RESOLVED") || strings.Count(r.out, "blocked") != 5 {
		t.Errorf("guest reached the network: %s %s", r.out, r.err)
	}
	// Even root in the guest has nothing to bring up.
	o, _, sink := collect()
	_, err := e.m.Exec(context.Background(), sb.ID, sandbox.ExecOptions{Argv: []string{"/bin/sh", "-c", "ip -o link show 2>&1; echo routes: $(ip route 2>&1 | wc -l)"}, Root: true}, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("as guest root:\n%s", o.String())
	if strings.Contains(o.String(), "eth") || !strings.Contains(o.String(), "routes: 0") {
		t.Errorf("guest has a network path: %s", o.String())
	}
}

func TestExecTimeoutKillsRunawayCode(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	start := time.Now()
	// The loop daemonises a child first; the whole tree must die.
	r := e.exec(sb.ID, 500*time.Millisecond, "/bin/sh", "-c", "(setsid sh -c 'while :; do :; done' burrow-runaway &) ; while :; do :; done")
	el := time.Since(start)
	t.Logf("runaway loop: status %+v after %v", r.st, el.Round(time.Millisecond))
	if !r.st.TimedOut || r.st.VMKilled || el > 3*time.Second {
		t.Errorf("status %+v after %v", r.st, el)
	}
	if got := strings.TrimSpace(e.sh(sb.ID, "ps -o args | grep -c 'burrow-[r]unaway'").out); got != "0" {
		t.Errorf("the daemonised runaway process survived the timeout (%s found)", got)
	}
}

func TestOutputCap(t *testing.T) {
	e := setup(t, func(c *sandbox.Config) { c.MaxOutput = 64 << 10 })
	sb := e.create(sandbox.CreateOptions{Cold: true})
	start := time.Now()
	r := e.exec(sb.ID, 20*time.Second, "/bin/sh", "-c", "yes burrow")
	t.Logf("`yes`: %d bytes forwarded, status %+v, %v", len(r.out), r.st, time.Since(start).Round(time.Millisecond))
	if !r.st.Truncated || len(r.out) != 64<<10 {
		t.Errorf("forwarded %d bytes, status %+v", len(r.out), r.st)
	}
	if got := e.sh(sb.ID, "echo ok").out; got != "ok\n" {
		t.Errorf("sandbox unusable after truncated exec: %q", got)
	}
}

func TestForkBombIsContained(t *testing.T) {
	e := setup(t, func(c *sandbox.Config) { c.PidsMax = 64 })
	victim := e.create(sandbox.CreateOptions{Cold: true})
	bystander := e.create(sandbox.CreateOptions{Cold: true})
	start := time.Now()
	r := e.exec(victim.ID, 3*time.Second, "/bin/sh", "-c", "bomb() { bomb | bomb & }; bomb; sleep 60")
	t.Logf("fork bomb: status %+v after %v; stderr tail %q", r.st, time.Since(start).Round(time.Millisecond), tail(r.err, 120))
	if !r.st.TimedOut {
		t.Errorf("status %+v", r.st)
	}
	// The task limit held, so the agent stayed responsive and cleaned up.
	got := strings.TrimSpace(e.sh(victim.ID, "ps -o pid | wc -l").out)
	t.Logf("victim process count after cleanup (incl. header and ps itself): %s", got)
	if got == "" {
		t.Error("victim sandbox is not usable after the fork bomb")
	}
	if got := e.sh(bystander.ID, "echo unaffected").out; got != "unaffected\n" {
		t.Errorf("neighbouring sandbox was affected: %q", got)
	}
}

func TestMemoryHogIsContained(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true, MemMiB: 128})
	bystander := e.create(sandbox.CreateOptions{Cold: true, MemMiB: 128})
	r := e.exec(sb.ID, 30*time.Second, "python3", "-c", "x = []\nwhile True: x.append(bytearray(8 << 20))")
	t.Logf("memory hog in a 128 MiB guest: status %+v", r.st)
	if r.st.Code != 137 || !r.st.OOMKilled {
		t.Errorf("status %+v, want SIGKILL by the guest OOM killer", r.st)
	}
	st, err := e.m.MachineStats(sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("host RSS of that VMM after the hog: %.1f MiB (guest size 128 MiB)", float64(st.RssKB)/1024)
	// VMM overhead on top of guest memory is a few MiB; the guest cannot
	// make the host process grow beyond its configured size.
	if st.RssKB > (128+32)*1024 {
		t.Errorf("VMM RSS %d kB exceeds guest memory + overhead", st.RssKB)
	}
	if got := e.sh(sb.ID, "echo alive").out; got != "alive\n" {
		t.Errorf("sandbox unusable after OOM: %q", got)
	}
	if got := e.sh(bystander.ID, "echo unaffected").out; got != "unaffected\n" {
		t.Errorf("neighbour affected: %q", got)
	}
}

// If code in the guest takes down the agent itself, the host's own deadline
// fires and the microVM is destroyed.
func TestWedgedGuestIsDestroyed(t *testing.T) {
	e := setup(t, func(c *sandbox.Config) { c.KillGrace = time.Second })
	sb := e.create(sandbox.CreateOptions{Cold: true})
	start := time.Now()
	o, _, sink := collect()
	// As guest root, freeze the agent so it can no longer enforce or
	// report anything, then spin.
	st, err := e.m.Exec(context.Background(), sb.ID, sandbox.ExecOptions{
		Argv: []string{"/bin/sh", "-c", "echo freezing; " + onAgent("STOP") + "; while :; do :; done"}, Root: true, Timeout: time.Second,
	}, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("wedged guest: status %+v after %v (output %q)", st, time.Since(start).Round(time.Millisecond), o.String())
	if !st.VMKilled || !st.TimedOut {
		t.Errorf("status %+v, want the VM to be killed", st)
	}
	if _, err := e.m.Get(sb.ID); err == nil {
		t.Error("sandbox still exists")
	}
	if procs := vmmProcesses(filepath.Join(e.home, "run-test")); len(procs) != 0 {
		t.Errorf("VMM still running: %v", procs)
	}
}

// A guest that shuts itself down is noticed and reaped.
func TestGuestShutdownIsReaped(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	// Killing the agent makes init power the machine off.
	_, _ = e.m.Exec(context.Background(), sb.ID, sandbox.ExecOptions{Argv: []string{"/bin/sh", "-c", onAgent("KILL")}, Root: true, Timeout: 5 * time.Second}, nil)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := e.m.Get(sb.ID); err != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("sandbox entry survived the guest shutting down")
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
