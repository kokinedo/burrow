package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/burrow/internal/vmm/fakevmm"
)

type fixture struct {
	t   *testing.T
	hv  *fakevmm.Hypervisor
	m   *Manager
	dir string
}

func newFixture(t *testing.T, tweak func(*Config)) *fixture {
	t.Helper()
	hv := fakevmm.New()
	dir := t.TempDir()
	cfg := Config{
		Hypervisor: hv, SnapshotDir: dir,
		MaxSandboxes: 8, DefaultMemMiB: 128, MaxTotalMiB: 8 * 128,
		DefaultTimeout: time.Second, KillGrace: 150 * time.Millisecond,
		ReadyTimeout: 500 * time.Millisecond, MaxOutput: 10_000,
	}
	if tweak != nil {
		tweak(&cfg)
	}
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, hv: hv, m: m, dir: dir}
	t.Cleanup(func() {
		m.Close()
		f.assertClean()
	})
	return f
}

// assertClean is the leak check: no machine alive, no snapshot file on disk.
func (f *fixture) assertClean() {
	f.t.Helper()
	if n := f.hv.Live(); n != 0 {
		f.t.Errorf("%d machines leaked", n)
	}
	entries, _ := os.ReadDir(f.dir)
	for _, e := range entries {
		f.t.Errorf("leaked snapshot file %s", e.Name())
	}
}

func (f *fixture) create(opts CreateOptions) Info {
	f.t.Helper()
	info, err := f.m.Create(context.Background(), opts)
	if err != nil {
		f.t.Fatalf("create: %v", err)
	}
	return info
}

func (f *fixture) out(id string, argv ...string) string {
	f.t.Helper()
	var buf bytes.Buffer
	st, err := f.m.Exec(context.Background(), id, ExecOptions{Argv: argv}, func(_ string, p []byte) { buf.Write(p) })
	if err != nil {
		f.t.Fatalf("exec %v: %v", argv, err)
	}
	if st.Code != 0 {
		f.t.Fatalf("exec %v: status %+v", argv, st)
	}
	return buf.String()
}

func TestCreateExecDestroy(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	if sb.State != StateReady || !sb.Cold || sb.MemMiB != 128 || sb.VCPUs != 1 {
		t.Fatalf("unexpected info %+v", sb)
	}
	if got := f.out(sb.ID, "echo", "hi", "there"); got != "hi there\n" {
		t.Fatalf("output %q", got)
	}
	var streams []string
	st, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"fail", "7"}}, func(s string, _ []byte) { streams = append(streams, s) })
	if err != nil || st.Code != 7 || len(streams) != 1 || streams[0] != Stderr {
		t.Fatalf("st=%+v err=%v streams=%v", st, err, streams)
	}
	if err := f.m.Destroy(sb.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.m.Destroy(sb.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second destroy: %v", err)
	}
	if _, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"echo"}}, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("exec after destroy: %v", err)
	}
	if f.hv.Live() != 0 {
		t.Fatal("machine still alive after destroy")
	}
}

func TestAdmissionControl(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxSandboxes = 3; c.MaxTotalMiB = 1024 })
	for i := 0; i < 3; i++ {
		f.create(CreateOptions{})
	}
	if _, err := f.m.Create(context.Background(), CreateOptions{}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("4th sandbox: %v", err)
	}
	// Destroying one frees a slot.
	_ = f.m.Destroy(f.m.List()[0].ID)
	f.create(CreateOptions{})
}

func TestMemoryBudget(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxTotalMiB = 512; c.MaxMemMiB = 512 })
	f.create(CreateOptions{MemMiB: 384})
	if _, err := f.m.Create(context.Background(), CreateOptions{MemMiB: 256}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("over budget: %v", err)
	}
	f.create(CreateOptions{MemMiB: 128})
}

func TestRejectsOutOfRangeShape(t *testing.T) {
	f := newFixture(t, nil)
	for _, o := range []CreateOptions{{VCPUs: 99}, {MemMiB: 1 << 20}, {MemMiB: 8}, {VCPUs: -1}} {
		if _, err := f.m.Create(context.Background(), o); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: %v", o, err)
		}
	}
	if f.hv.Boots != 0 {
		t.Fatal("an invalid request reached the hypervisor")
	}
}

// Concurrent creates must not overshoot the cap: admission is decided under
// the lock and counts sandboxes that are still starting.
func TestAdmissionIsRaceFree(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxSandboxes = 4 })
	f.hv.BootDelay = 20 * time.Millisecond
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, rejected := 0, 0
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.m.Create(context.Background(), CreateOptions{})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if errors.Is(err, ErrCapacity) {
				rejected++
			} else {
				t.Errorf("unexpected error %v", err)
			}
		}()
	}
	wg.Wait()
	if ok != 4 || rejected != 16 || f.hv.Live() != 4 {
		t.Fatalf("ok=%d rejected=%d live=%d", ok, rejected, f.hv.Live())
	}
}

func TestExecTimeoutEnforcedByAgentKeepsSandbox(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	start := time.Now()
	st, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"sleep", "5000"}, Timeout: 50 * time.Millisecond}, nil)
	if err != nil || !st.TimedOut || st.VMKilled {
		t.Fatalf("st=%+v err=%v", st, err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("timeout was not enforced promptly")
	}
	if got := f.out(sb.ID, "echo", "still", "here"); got != "still here\n" {
		t.Fatalf("sandbox unusable after a timed-out exec: %q", got)
	}
}

// If the guest stops answering, the host does not wait forever and does not
// trust it: the whole microVM is destroyed.
func TestUnresponsiveGuestIsKilled(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	start := time.Now()
	st, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"hang"}, Timeout: 50 * time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !st.TimedOut || !st.VMKilled {
		t.Fatalf("status %+v", st)
	}
	if d := time.Since(start); d < 150*time.Millisecond || d > 2*time.Second {
		t.Fatalf("killed after %v, want timeout+grace", d)
	}
	if _, err := f.m.Get(sb.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("sandbox still registered: %v", err)
	}
	if f.hv.Live() != 0 {
		t.Fatal("machine survived")
	}
	if f.m.Stats().VMKills != 1 {
		t.Fatal("vm kill not counted")
	}
}

func TestTimeoutIsClamped(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxTimeout = 80 * time.Millisecond })
	sb := f.create(CreateOptions{})
	st, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"sleep", "5000"}, Timeout: time.Hour}, nil)
	if err != nil || !st.TimedOut {
		t.Fatalf("st=%+v err=%v", st, err)
	}
}

// The fake agent's "spew" ignores the cap, like a compromised guest would.
// The host must still never forward more than MaxOutput bytes.
func TestOutputCapEnforcedByHost(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	n := 0
	st, err := f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"spew", "5000000"}}, func(_ string, p []byte) { n += len(p) })
	if err != nil {
		t.Fatal(err)
	}
	if !st.Truncated || n != 10_000 {
		t.Fatalf("forwarded %d bytes, status %+v", n, st)
	}
	// Under the cap nothing is cut.
	n = 0
	st, _ = f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"spew", "9999"}}, func(_ string, p []byte) { n += len(p) })
	if st.Truncated || n != 9999 {
		t.Fatalf("forwarded %d bytes, status %+v", n, st)
	}
}

func TestCancelExec(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); cancel() }()
	_, err := f.m.Exec(ctx, sb.ID, ExecOptions{Argv: []string{"hang"}, Timeout: 10 * time.Second}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if _, err := f.m.Get(sb.ID); err != nil {
		t.Fatal("cancelling an exec must not destroy the sandbox")
	}
}

func TestSnapshotRestore(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	if err := f.m.WriteFile(context.Background(), sb.ID, "/workspace/a", []byte("before"), 0); err != nil {
		t.Fatal(err)
	}
	snap, err := f.m.Snapshot(context.Background(), sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Bytes == 0 || snap.Source != sb.ID {
		t.Fatalf("snapshot %+v", snap)
	}
	// The source keeps running and keeps changing.
	_ = f.m.WriteFile(context.Background(), sb.ID, "/workspace/a", []byte("after"), 0)

	r := f.create(CreateOptions{Snapshot: snap.ID})
	if r.Cold || r.Snapshot != snap.ID || r.Parent != sb.ID {
		t.Fatalf("restored info %+v", r)
	}
	if got := f.out(r.ID, "cat", "/workspace/a"); got != "before" {
		t.Fatalf("restored sandbox sees %q", got)
	}
	if f.hv.Get(r.ID).Thaws != 1 {
		t.Fatal("restored guest was not thawed exactly once")
	}
	if f.hv.Get(sb.ID).Thaws != 0 {
		t.Fatal("cold-booted guest must not be thawed")
	}
	b, err := f.m.ReadFile(context.Background(), sb.ID, "/workspace/a", 100)
	if err != nil || string(b) != "after" {
		t.Fatalf("source sees %q, %v", b, err)
	}
	if _, err := f.m.ReadFile(context.Background(), sb.ID, "/workspace/a", 2); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized read: %v", err)
	}
	if err := f.m.DeleteSnapshot(snap.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.m.Create(context.Background(), CreateOptions{Snapshot: snap.ID}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("restore from deleted snapshot: %v", err)
	}
}

func TestForkChildrenDivergeAndSnapshotIsEphemeral(t *testing.T) {
	f := newFixture(t, nil)
	parent := f.create(CreateOptions{})
	ctx := context.Background()
	_ = f.m.WriteFile(ctx, parent.ID, "/state", []byte("shared"), 0)
	res, err := f.m.Fork(ctx, parent.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Children) != 3 {
		t.Fatalf("children: %d", len(res.Children))
	}
	seen := map[string]bool{}
	for i, c := range res.Children {
		if c.Parent != parent.ID || c.State != StateReady || seen[c.ID] {
			t.Fatalf("child %d: %+v", i, c)
		}
		seen[c.ID] = true
		if got := f.out(c.ID, "cat", "/state"); got != "shared" {
			t.Fatalf("child %d did not inherit state: %q", i, got)
		}
		_ = f.m.WriteFile(ctx, c.ID, "/state", []byte{byte('A' + i)}, 0)
	}
	for i, c := range res.Children {
		if got := f.out(c.ID, "cat", "/state"); got != string(rune('A'+i)) {
			t.Fatalf("child %d sees a sibling's write: %q", i, got)
		}
	}
	if got := f.out(parent.ID, "cat", "/state"); got != "shared" {
		t.Fatalf("parent was modified by its children: %q", got)
	}
	// The fork snapshot is gone as soon as the children are up.
	if n := len(f.m.Snapshots()); n != 0 {
		t.Fatalf("%d snapshots left after fork", n)
	}
	if entries, _ := os.ReadDir(f.dir); len(entries) != 0 {
		t.Fatalf("snapshot files left on disk: %v", entries)
	}
}

func TestForkIsAllOrNothing(t *testing.T) {
	f := newFixture(t, nil)
	parent := f.create(CreateOptions{})
	f.hv.RestoreErr = errors.New("injected restore failure")
	if _, err := f.m.Fork(context.Background(), parent.ID, 3); err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("err = %v", err)
	}
	if f.hv.Live() != 1 {
		t.Fatalf("%d machines alive, want only the parent", f.hv.Live())
	}
	if entries, _ := os.ReadDir(f.dir); len(entries) != 0 {
		t.Fatalf("snapshot files left after failed fork: %v", entries)
	}
	if got := f.out(parent.ID, "echo", "ok"); got != "ok\n" {
		t.Fatal("parent unusable after failed fork")
	}
}

func TestForkRespectsCapacity(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxSandboxes = 3 })
	parent := f.create(CreateOptions{})
	if _, err := f.m.Fork(context.Background(), parent.ID, 3); !errors.Is(err, ErrCapacity) {
		t.Fatalf("err = %v", err)
	}
	if f.hv.Live() != 1 {
		t.Fatalf("%d machines alive after rejected fork", f.hv.Live())
	}
}

func TestSnapshotWaitsForRunningExec(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	execDone := make(chan time.Time, 1)
	go func() {
		_, _ = f.m.Exec(context.Background(), sb.ID, ExecOptions{Argv: []string{"sleep", "120"}}, nil)
		execDone <- time.Now()
	}()
	time.Sleep(20 * time.Millisecond)
	if _, err := f.m.Snapshot(context.Background(), sb.ID); err != nil {
		t.Fatal(err)
	}
	snapDone := time.Now()
	if finished := <-execDone; finished.After(snapDone) {
		t.Fatal("snapshot was taken while an exec was still in flight")
	}
}

func TestTemplateMakesCreateRestore(t *testing.T) {
	f := newFixture(t, nil)
	tmpl, err := f.m.Warm(context.Background(), "import json")
	if err != nil {
		t.Fatal(err)
	}
	if f.hv.Live() != 0 {
		t.Fatal("the template's builder VM was not destroyed")
	}
	sb := f.create(CreateOptions{})
	if sb.Cold || sb.Snapshot != tmpl.ID || !sb.Session || sb.Parent != "" {
		t.Fatalf("info %+v", sb)
	}
	if f.hv.Boots != 1 || f.hv.Restores != 1 {
		t.Fatalf("boots=%d restores=%d", f.hv.Boots, f.hv.Restores)
	}
	// Asking for a different shape cannot use the template.
	if c := f.create(CreateOptions{MemMiB: 192}); !c.Cold {
		t.Fatal("custom memory size was served from the template")
	}
	if c := f.create(CreateOptions{Cold: true}); !c.Cold {
		t.Fatal("Cold was ignored")
	}
}

func TestLifetimeExpiry(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.Lifetime = 60 * time.Millisecond })
	sb := f.create(CreateOptions{})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := f.m.Get(sb.ID); errors.Is(err, ErrNotFound) {
			if f.hv.Live() != 0 {
				t.Fatal("expired sandbox's machine is still alive")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("sandbox outlived its lifetime")
}

func TestCrashedMachineIsReaped(t *testing.T) {
	f := newFixture(t, nil)
	sb := f.create(CreateOptions{})
	f.hv.Get(sb.ID).Crash()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := f.m.Get(sb.ID); errors.Is(err, ErrNotFound) {
			if st := f.m.Stats(); st.Sandboxes != 0 || st.GuestMemMiB != 0 {
				t.Fatalf("stats after reap: %+v", st)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("dead machine left a sandbox entry behind")
}

func TestFailedStartReleasesEverything(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxSandboxes = 1 })
	f.hv.BootErr = errors.New("no kvm for you")
	if _, err := f.m.Create(context.Background(), CreateOptions{}); err == nil {
		t.Fatal("expected error")
	}
	// The slot must be free again.
	sb := f.create(CreateOptions{})
	_ = f.m.Destroy(sb.ID)

	// A machine that boots but whose agent never answers is killed.
	f.hv.NeverReady = true
	if _, err := f.m.Create(context.Background(), CreateOptions{}); err == nil {
		t.Fatal("expected readiness timeout")
	}
	if f.hv.Live() != 0 {
		t.Fatal("machine that never became ready was leaked")
	}
	if st := f.m.Stats(); st.Sandboxes != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestCloseDuringStartLeavesNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.hv.BootDelay = 80 * time.Millisecond
	errc := make(chan error, 4)
	for i := 0; i < 4; i++ {
		go func() {
			_, err := f.m.Create(context.Background(), CreateOptions{})
			errc <- err
		}()
	}
	time.Sleep(20 * time.Millisecond)
	f.m.Close()
	if f.hv.Live() != 0 {
		t.Fatalf("%d machines alive after Close returned", f.hv.Live())
	}
	for i := 0; i < 4; i++ {
		if err := <-errc; err == nil {
			t.Error("create succeeded although the manager closed mid-start")
		}
	}
	if _, err := f.m.Create(context.Background(), CreateOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("create after close: %v", err)
	}
}

// A randomised churn of every operation, run under -race in CI. Whatever the
// interleaving, Close must leave no machine and no snapshot file.
func TestChurnLeavesNothingBehind(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxSandboxes = 16; c.MaxTotalMiB = 16 * 128 })
	ctx := context.Background()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				sb, err := f.m.Create(ctx, CreateOptions{})
				if err != nil {
					continue
				}
				_, _ = f.m.Exec(ctx, sb.ID, ExecOptions{Argv: []string{"echo", "x"}}, nil)
				switch (w + i) % 4 {
				case 0:
					if res, err := f.m.Fork(ctx, sb.ID, 2); err == nil {
						for _, c := range res.Children {
							_, _ = f.m.Exec(ctx, c.ID, ExecOptions{Argv: []string{"echo", "y"}}, nil)
							if i%2 == 0 {
								_ = f.m.Destroy(c.ID)
							}
						}
					}
				case 1:
					if s, err := f.m.Snapshot(ctx, sb.ID); err == nil && i%2 == 0 {
						_ = f.m.DeleteSnapshot(s.ID)
					}
				case 2:
					go func() { _, _ = f.m.Exec(ctx, sb.ID, ExecOptions{Argv: []string{"sleep", "30"}}, nil) }()
				}
				if i%3 != 0 {
					_ = f.m.Destroy(sb.ID)
				}
			}
		}()
	}
	wg.Wait()
	f.m.Close()
	f.assertClean()
	st := f.m.Stats()
	if st.Created != st.Destroyed {
		t.Fatalf("created %d != destroyed %d", st.Created, st.Destroyed)
	}
}

func TestStaleSnapshotFilesAreRemovedOnStart(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "snap-deadbeef.mem")
	if err := os.WriteFile(stale, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := New(Config{Hypervisor: fakevmm.New(), SnapshotDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale snapshot file survived a restart")
	}
}
