//go:build linux

package kvm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/burrow/internal/sandbox"
)

func TestSnapshotRestore(t *testing.T) {
	e := setup(t, nil)
	src := e.create(sandbox.CreateOptions{Cold: true})
	e.sh(src.ID, "echo on-disk-state > /workspace/note.txt")
	if r := e.py(src.ID, "counter = 41\nimport os\npid = os.getpid()\nprint('loaded')"); r.out != "loaded\n" {
		t.Fatalf("session: %+v", r)
	}
	snap, err := e.m.Snapshot(context.Background(), src.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("snapshot: %.1f MiB, pause %.1f ms, write %.1f ms, resume %.1f ms", float64(snap.Bytes)/(1<<20), snap.PauseMs, snap.WriteMs, snap.ResumeMs)

	// The source diverges after the snapshot.
	e.sh(src.ID, "echo changed > /workspace/note.txt")
	e.py(src.ID, "counter = -1")

	r := e.create(sandbox.CreateOptions{Snapshot: snap.ID})
	t.Logf("restore ready in %.1f ms, phases %+v", r.ReadyMs, r.Phases)
	if r.Cold {
		t.Fatal("expected a restore")
	}
	if got := e.sh(r.ID, "cat /workspace/note.txt").out; got != "on-disk-state\n" {
		t.Errorf("restored filesystem: %q", got)
	}
	// The interpreter process itself survived: same PID, same heap.
	got := e.py(r.ID, "counter += 1\nprint(counter, os.getpid() == pid)")
	if got.out != "42 True\n" {
		t.Errorf("restored session: %+v", got)
	}
	if got := e.py(src.ID, "print(counter)").out; got != "-1\n" {
		t.Errorf("source session was affected: %q", got)
	}
	// Which backend served the restored guest's memory.
	if st, err := e.m.MachineStats(r.ID); err == nil {
		t.Logf("restored VMM: RSS %.1f MiB, PSS %.1f MiB, userfaultfd served %d faults (%.1f MiB)", float64(st.RssKB)/1024, float64(st.PssKB)/1024, st.UffdFaults, float64(st.UffdCopiedKB)/1024)
		if os.Getenv("BURROW_RESTORE") != "file" && st.UffdFaults == 0 {
			t.Error("uffd backend is the default but served no faults")
		}
	}
	// The guest clock was corrected after the restore.
	clock := e.sh(r.ID, "date +%s").out
	var guest int64
	for _, ch := range strings.TrimSpace(clock) {
		guest = guest*10 + int64(ch-'0')
	}
	if d := time.Now().Unix() - guest; d < -2 || d > 2 {
		t.Errorf("guest clock is %d s off after restore", d)
	}
}

// The headline feature: fork a live sandbox and let the children diverge.
func TestForkLiveSession(t *testing.T) {
	e := setup(t, nil)
	parent := e.create(sandbox.CreateOptions{Cold: true})
	prepare := `
import os, random
data = [i * i for i in range(200000)]   # state that is expensive to rebuild
random.seed(7)
open('/workspace/shared.txt', 'w').write('from parent')
print(len(data))
`
	if r := e.py(parent.ID, prepare); r.out != "200000\n" {
		t.Fatalf("setup: %+v", r)
	}
	res, err := e.m.Fork(context.Background(), parent.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("fork of 3: snapshot %.1f ms, restore %.1f ms, total %.1f ms", res.SnapshotMs, res.RestoreMs, res.TotalMs)

	var wg sync.WaitGroup
	outs := make([]result, 3)
	for i, c := range res.Children {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each child mutates the inherited heap and filesystem its own way.
			outs[i] = e.py(c.ID, strings.ReplaceAll(`
data.append(IDX)
open('/workspace/shared.txt', 'a').write(' + child IDX')
print(len(data), data[-1], open('/workspace/shared.txt').read(), '|', os.urandom(8).hex(), '|', random.random())
`, "IDX", fmt.Sprint(i)))
		}()
	}
	wg.Wait()
	urandom := map[string]bool{}
	var prng []string
	for i, o := range outs {
		parts := strings.Split(strings.TrimSpace(o.out), " | ")
		if len(parts) != 3 {
			t.Fatalf("child %d: %+v", i, o)
		}
		want := fmt.Sprintf("200001 %d from parent + child %d", i, i)
		if parts[0] != want {
			t.Errorf("child %d state = %q, want %q", i, parts[0], want)
		}
		urandom[parts[1]] = true
		prng = append(prng, parts[2])
	}
	// The kernel RNG is reseeded on restore, so children do not share
	// "random" bytes.
	if len(urandom) != 3 {
		t.Errorf("children produced duplicate os.urandom output: %v", urandom)
	}
	// A userspace PRNG seeded before the fork is plain memory and is
	// therefore identical in every child. This is inherent to forking and
	// is documented, not hidden.
	if prng[0] == prng[1] && prng[1] == prng[2] {
		t.Logf("as documented, userspace PRNG state is shared by children: random.random() = %s in all three", prng[0])
	} else {
		t.Errorf("userspace PRNG diverged across children, which contradicts the docs: %v", prng)
	}
	// The parent never saw any of it and is still running.
	if got := e.py(parent.ID, "print(len(data), open('/workspace/shared.txt').read())").out; got != "200000 from parent\n" {
		t.Errorf("parent state = %q", got)
	}
	// The fork snapshot was unlinked once the children were up, yet the
	// children keep working: make one touch a lot of memory it has never
	// faulted in.
	if n := len(e.m.Snapshots()); n != 0 {
		t.Errorf("%d snapshots remain after fork", n)
	}
	if left := dirEntries(filepath.Join(e.home, "snapshots-test")); len(left) != 0 {
		t.Errorf("snapshot files remain after fork: %v", left)
	}
	if got := e.py(res.Children[0].ID, "big = bytearray(64 << 20)\nprint(sum(data) % 1000, len(big))"); got.st.Code != 0 {
		t.Errorf("child failed after its snapshot was unlinked: %+v", got)
	}
	// Forks of forks work too.
	res2, err := e.m.Fork(context.Background(), res.Children[1].ID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := e.py(res2.Children[1].ID, "print(data[-1])").out; got != "1\n" {
		t.Errorf("grandchild state = %q", got)
	}
}

func TestManyConcurrentRestores(t *testing.T) {
	e := setup(t, nil)
	if _, err := e.m.Warm(context.Background(), "import json, re, math"); err != nil {
		t.Fatal(err)
	}
	const n = 24
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			info, err := e.m.Create(context.Background(), sandbox.CreateOptions{})
			if err != nil {
				t.Errorf("create %d: %v", i, err)
				return
			}
			want := fmt.Sprintf("{\"i\": %d}\n", i)
			if r := e.py(info.ID, fmt.Sprintf("print(json.dumps({'i': %d}))", i)); r.out != want {
				t.Errorf("sandbox %d: %+v", i, r)
			}
		}()
	}
	wg.Wait()
	t.Logf("%d sandboxes restored and exercised concurrently in %v", n, time.Since(start).Round(time.Millisecond))
	if got := len(vmmProcesses(filepath.Join(e.home, "run-test"))); got != n {
		t.Errorf("%d VMM processes, want %d", got, n)
	}
}
