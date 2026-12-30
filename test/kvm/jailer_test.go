//go:build linux

package kvm

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/kokinedo/burrow/internal/sandbox"
)

// With BURROW_JAILER=1 every VMM runs under the Firecracker jailer. This test
// checks from the host that the confinement is real.
func TestJailerConfinement(t *testing.T) {
	if os.Getenv("BURROW_JAILER") != "1" {
		t.Skip("set BURROW_JAILER=1 (and run as root) to test jailer confinement")
	}
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	if got := e.sh(sb.ID, "echo jailed").out; got != "jailed\n" {
		t.Fatalf("exec in jailed VM: %q", got)
	}
	st, err := e.m.MachineStats(sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	status, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", st.PID))
	var uid, nspid, seccomp, noNewPrivs string
	for _, line := range strings.Split(string(status), "\n") {
		switch {
		case strings.HasPrefix(line, "Uid:"):
			uid = strings.Join(strings.Fields(line)[1:], " ")
		case strings.HasPrefix(line, "NSpid:"):
			nspid = strings.Join(strings.Fields(line)[1:], " ")
		case strings.HasPrefix(line, "Seccomp:"):
			seccomp = strings.Fields(line)[1]
		case strings.HasPrefix(line, "NoNewPrivs:"):
			noNewPrivs = strings.Fields(line)[1]
		}
	}
	// What the VMM can see as "/": only the contents of its jail.
	var visible []string
	entries, _ := os.ReadDir(fmt.Sprintf("/proc/%d/root", st.PID))
	for _, en := range entries {
		visible = append(visible, en.Name())
	}
	cg, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", st.PID))
	t.Logf("VMM pid %d: uid [%s], NSpid [%s], seccomp mode %s, no_new_privs %s", st.PID, uid, nspid, seccomp, noNewPrivs)
	t.Logf("VMM filesystem root contains: %v", visible)
	t.Logf("VMM cgroup: %s", strings.TrimSpace(string(cg)))
	if uid != "64000 64000 64000 64000" {
		t.Errorf("VMM uids = %q, want the unprivileged jail uid", uid)
	}
	for _, name := range visible {
		switch name {
		case "etc", "usr", "home", "root", "bin", "proc", "sys":
			t.Errorf("VMM can see host directory /%s: it is not confined to its jail", name)
		}
	}
	if len(visible) == 0 || len(visible) > 12 {
		t.Errorf("unexpected jail contents: %v", visible)
	}
	if f := strings.Fields(nspid); len(f) != 2 || f[1] != "1" {
		t.Errorf("VMM is not PID 1 of its own PID namespace: NSpid = %q", nspid)
	}
	if seccomp != "2" {
		t.Errorf("seccomp filter is not active on the VMM (mode %s)", seccomp)
	}
	if !strings.Contains(string(cg), "/burrow/"+sb.ID) {
		t.Errorf("VMM is not in its own cgroup: %s", cg)
	}
	for _, f := range []string{"memory.max", "pids.max"} {
		b, _ := os.ReadFile("/sys/fs/cgroup/burrow/" + sb.ID + "/" + f)
		t.Logf("cgroup %s = %s", f, strings.TrimSpace(string(b)))
		if strings.TrimSpace(string(b)) == "max" || len(b) == 0 {
			t.Errorf("%s is not limited", f)
		}
	}
}

// Seccomp is on even without the jailer: Firecracker installs its default
// filters itself.
func TestSeccompActive(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	st, err := e.m.MachineStats(sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	status, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", st.PID))
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "Seccomp:") {
			t.Logf("VMM %s", line)
			if strings.Fields(line)[1] != "2" {
				t.Errorf("seccomp filter not active: %s", line)
			}
			return
		}
	}
	t.Error("no Seccomp line in /proc/pid/status")
}
