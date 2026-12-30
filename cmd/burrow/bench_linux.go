//go:build linux

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/kokinedo/burrow/internal/sandbox"
	"github.com/kokinedo/burrow/internal/vmm"
)

// Summary describes a set of latency samples in milliseconds.
type Summary struct {
	N    int     `json:"n"`
	Min  float64 `json:"min"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

func summarize(xs []float64) Summary {
	if len(xs) == 0 {
		return Summary{}
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	// Nearest-rank percentiles: every reported value is a real sample.
	pct := func(p float64) float64 { return s[int(math.Ceil(p*float64(len(s))))-1] }
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	r := func(x float64) float64 { return math.Round(x*100) / 100 }
	return Summary{N: len(s), Min: r(s[0]), P50: r(pct(0.50)), P90: r(pct(0.90)), P99: r(pct(0.99)), Max: r(s[len(s)-1]), Mean: r(sum / float64(len(s)))}
}

// ForkRow is one row of the fork table.
type ForkRow struct {
	Children int     `json:"children"`
	Total    Summary `json:"total_ms"`
	Snapshot Summary `json:"snapshot_ms"`
	Restore  Summary `json:"restore_all_children_ms"`
}

// MemRow is host memory accounting averaged over a set of idle VMs.
type MemRow struct {
	VMs            int     `json:"vms"`
	GuestMiB       int     `json:"guest_mib"`
	RssMiB         float64 `json:"rss_mib_avg"`
	PssMiB         float64 `json:"pss_mib_avg"`
	PrivateDirtyMB float64 `json:"private_dirty_mib_avg"`
}

// Results is the full benchmark report written to docs/results.json.
type Results struct {
	MeasuredAt string            `json:"measured_at"`
	Host       map[string]string `json:"host"`
	GuestMiB   int               `json:"guest_mem_mib"`
	VCPUs      int               `json:"guest_vcpus"`

	ColdBoot       Summary            `json:"cold_boot_ms"`
	ColdPhases     map[string]float64 `json:"cold_boot_phase_mean_ms"`
	Restore        Summary            `json:"restore_ms"`
	RestorePhases  map[string]float64 `json:"restore_phase_mean_ms"`
	ColdBootJailer *Summary           `json:"cold_boot_jailer_ms,omitempty"`
	RestoreJailer  *Summary           `json:"restore_jailer_ms,omitempty"`
	JailerNote     string             `json:"jailer_note,omitempty"`

	SnapshotTotal Summary `json:"snapshot_ms"`
	SnapshotWrite Summary `json:"snapshot_write_ms"`
	SnapshotMiB   float64 `json:"snapshot_mib"`
	Destroy       Summary `json:"destroy_ms"`

	ExecTrue    Summary `json:"exec_true_ms"`
	ExecPython  Summary `json:"exec_python_process_ms"`
	SessionPass Summary `json:"session_run_ms"`

	Fork []ForkRow `json:"fork"`

	MemCold     MemRow `json:"memory_cold_boot_idle"`
	MemRestored MemRow `json:"memory_restored_idle"`

	// FirstTouch quantifies the cost that a lazy restore defers: the first
	// access to each page of restored memory faults it in from the snapshot.
	// It is measured for both restore backends.
	FirstTouch      FirstTouch `json:"first_touch_uffd"`
	FirstTouchFile  FirstTouch `json:"first_touch_file"`
	RestoreFile     Summary    `json:"restore_file_backend_ms"`
	MemRestoredFile MemRow     `json:"memory_restored_idle_file_backend"`

	Concurrent struct {
		VMs         int     `json:"vms"`
		StartAllMs  float64 `json:"start_all_ms"`
		Parallelism int     `json:"create_parallelism"`
		TotalPssMiB float64 `json:"total_pss_mib"`
		AllAnswered bool    `json:"all_answered"`
	} `json:"max_concurrent"`
}

// FirstTouch is one backend's first-access costs, p50 in milliseconds, timed
// inside the guest.
type FirstTouch struct {
	Backend           string  `json:"backend"`
	MiB               int     `json:"mib"`
	N                 int     `json:"n"`
	ColdAllocMs       float64 `json:"cold_boot_allocate_and_fill_ms"`
	RestoredAllocMs   float64 `json:"restored_allocate_and_fill_ms"`
	ChildFirstReadMs  float64 `json:"fork_child_first_read_ms"`
	ChildSecondReadMs float64 `json:"fork_child_second_read_ms"`
	ChildFirstWriteMs float64 `json:"fork_child_first_write_ms"`
	ChildWriteAfterRd float64 `json:"fork_child_first_write_after_read_ms"`
	HeapObjects       int     `json:"heap_objects"`
	HeapBuildMs       float64 `json:"heap_build_in_parent_ms"`
	HeapFirstWalkMs   float64 `json:"fork_child_first_heap_walk_ms"`
	HeapSecondWalkMs  float64 `json:"fork_child_second_heap_walk_ms"`
}

func measureFirstTouch(ctx context.Context, m *sandbox.Manager, backend string, iters int) (FirstTouch, error) {
	const mib = 64
	const objects = 400_000
	ft := FirstTouch{Backend: backend, MiB: mib, N: iters, HeapObjects: objects}
	num := func(id, code string) (float64, error) {
		var got []byte
		st, err := m.Run(ctx, id, code, time.Minute, func(_ string, p []byte) { got = append(got, p...) })
		if err != nil || st.Code != 0 {
			return 0, fmt.Errorf("first-touch probe failed: %v %+v %s", err, st, got)
		}
		var v float64
		_, err = fmt.Sscanf(string(got), "%f", &v)
		return v, err
	}
	timed := func(body string) string {
		return "import time\n_t = time.perf_counter()\n" + body + "\nprint((time.perf_counter() - _t) * 1000)"
	}
	alloc := timed(fmt.Sprintf("_b = bytearray(b'\\x01') * (%d << 20)", mib)) + "\ndel _b"
	read := timed("_s = sum(memoryview(buf)[::4096])")
	write := timed("buf[::4096] = bytes(len(buf) // 4096)")
	build := timed(fmt.Sprintf("objs = [(str(i), '%%.1f' %% (i * 0.37)) for i in range(%d)]", objects))
	walk := timed("_n = 0\nfor _a, _b in objs: _n += len(_b)")
	var coldA, restA, r1, r2, w1, war, hb, h1, h2 []float64
	for i := 0; i < iters; i++ {
		c, err := m.Create(ctx, sandbox.CreateOptions{Cold: true})
		if err != nil {
			return ft, err
		}
		v, err := num(c.ID, alloc)
		_ = m.Destroy(c.ID)
		if err != nil {
			return ft, err
		}
		coldA = append(coldA, v)

		p, err := m.Create(ctx, sandbox.CreateOptions{})
		if err != nil {
			return ft, err
		}
		ids := []string{p.ID}
		cleanup := func() {
			for _, id := range ids {
				_ = m.Destroy(id)
			}
		}
		if v, err = num(p.ID, alloc); err != nil {
			cleanup()
			return ft, err
		}
		restA = append(restA, v)
		// State to inherit: a flat buffer and a heap of small objects.
		if _, err := m.Run(ctx, p.ID, fmt.Sprintf("import os\nbuf = bytearray(os.urandom(4096) * (%d * 256))", mib), time.Minute, nil); err != nil {
			cleanup()
			return ft, err
		}
		if v, err = num(p.ID, build); err != nil {
			cleanup()
			return ft, err
		}
		hb = append(hb, v)
		f, err := m.Fork(ctx, p.ID, 3)
		if err != nil {
			cleanup()
			return ft, err
		}
		reader, writer, walker := f.Children[0].ID, f.Children[1].ID, f.Children[2].ID
		ids = append(ids, reader, writer, walker)
		probes := []struct {
			id, code string
			dst      *[]float64
		}{
			{reader, read, &r1}, {reader, read, &r2},
			// The reader's pages are now mapped. Writing to them is the
			// path that is expensive with the file backend.
			{reader, write, &war},
			{writer, write, &w1},
			{walker, walk, &h1}, {walker, walk, &h2},
		}
		for _, pr := range probes {
			if v, err = num(pr.id, pr.code); err != nil {
				cleanup()
				return ft, err
			}
			*pr.dst = append(*pr.dst, v)
		}
		cleanup()
	}
	p50 := func(xs []float64) float64 { return summarize(xs).P50 }
	ft.ColdAllocMs, ft.RestoredAllocMs = p50(coldA), p50(restA)
	ft.ChildFirstReadMs, ft.ChildSecondReadMs = p50(r1), p50(r2)
	ft.ChildFirstWriteMs, ft.ChildWriteAfterRd = p50(w1), p50(war)
	ft.HeapBuildMs, ft.HeapFirstWalkMs, ft.HeapSecondWalkMs = p50(hb), p50(h1), p50(h2)
	return ft, nil
}

func phaseMeans(acc map[string][]float64) map[string]float64 {
	out := map[string]float64{}
	for k, v := range acc {
		out[k] = summarize(v).Mean
	}
	return out
}

func addPhases(acc map[string][]float64, ph []vmm.Phase) {
	for _, p := range ph {
		acc[p.Name] = append(acc[p.Name], p.Ms)
	}
}

func bench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	out := fs.String("out", "docs/results.json", "write JSON results here")
	md := fs.String("md", "docs/RESULTS.md", "write the Markdown report here")
	scale := fs.Float64("scale", 1, "multiply iteration counts (0.1 for a quick run)")
	concurrent := fs.Int("concurrent", 100, "how many VMs to run at once in the concurrency test")
	previous := fs.String("previous", "", "an earlier results.json to show next to this run")
	render := fs.Bool("render", false, "do not measure: regenerate the Markdown report from -out")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var prev *Results
	if *previous != "" {
		b, err := os.ReadFile(*previous)
		if err != nil {
			return err
		}
		prev = &Results{}
		if err := json.Unmarshal(b, prev); err != nil {
			return err
		}
	}
	if *render {
		b, err := os.ReadFile(*out)
		if err != nil {
			return err
		}
		var r Results
		if err := json.Unmarshal(b, &r); err != nil {
			return err
		}
		return os.WriteFile(*md, []byte(renderResults(r, prev)), 0o644)
	}
	n := func(base int) int {
		v := int(float64(base) * *scale)
		if v < 3 {
			v = 3
		}
		return v
	}
	res := Results{MeasuredAt: time.Now().UTC().Format(time.RFC3339), Host: hostInfo(), GuestMiB: 256, VCPUs: 1}
	step := func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bench: "+format+"\n", a...) }

	m, _, err := newManager(hostOpts{runDir: "run-bench", maxSandboxes: *concurrent + 8, logLevel: slog.LevelError})
	if err != nil {
		return err
	}
	defer m.Close()

	timeDestroy := func(id string) float64 {
		t := time.Now()
		_ = m.Destroy(id)
		return float64(time.Since(t).Microseconds()) / 1000
	}

	// Cold boot: process start to first answer from the guest agent.
	step("cold boot x%d", n(50))
	var cold, destroy []float64
	phases := map[string][]float64{}
	for i := 0; i < n(50); i++ {
		sb, err := m.Create(ctx, sandbox.CreateOptions{Cold: true})
		if err != nil {
			return err
		}
		cold = append(cold, sb.ReadyMs)
		addPhases(phases, sb.Phases)
		destroy = append(destroy, timeDestroy(sb.ID))
	}
	res.ColdBoot, res.ColdPhases = summarize(cold), phaseMeans(phases)

	step("building template")
	tmpl, err := m.Warm(ctx, TemplatePrelude)
	if err != nil {
		return err
	}
	res.SnapshotMiB = math.Round(float64(tmpl.Bytes)/(1<<20)*10) / 10

	// Restore: same end point (agent answers, clock and RNG fixed up).
	step("restore x%d", n(200))
	var restore []float64
	phases = map[string][]float64{}
	for i := 0; i < n(200); i++ {
		sb, err := m.Create(ctx, sandbox.CreateOptions{})
		if err != nil {
			return err
		}
		if sb.Cold {
			return fmt.Errorf("expected a restore")
		}
		restore = append(restore, sb.ReadyMs)
		addPhases(phases, sb.Phases)
		destroy = append(destroy, timeDestroy(sb.ID))
	}
	res.Restore, res.RestorePhases, res.Destroy = summarize(restore), phaseMeans(phases), summarize(destroy)

	// Exec round trips on one restored sandbox.
	sb, err := m.Create(ctx, sandbox.CreateOptions{})
	if err != nil {
		return err
	}
	timeIt := func(count int, f func() error) (Summary, error) {
		var xs []float64
		for i := 0; i < count; i++ {
			t := time.Now()
			if err := f(); err != nil {
				return Summary{}, err
			}
			xs = append(xs, float64(time.Since(t).Microseconds())/1000)
		}
		return summarize(xs), nil
	}
	okExec := func(argv ...string) func() error {
		return func() error {
			st, err := m.Exec(ctx, sb.ID, sandbox.ExecOptions{Argv: argv}, nil)
			if err == nil && st.Code != 0 {
				err = fmt.Errorf("%v exited %d", argv, st.Code)
			}
			return err
		}
	}
	step("exec round trips")
	if res.ExecTrue, err = timeIt(n(500), okExec("/bin/true")); err != nil {
		return err
	}
	if res.ExecPython, err = timeIt(n(100), okExec("python3", "-c", "pass")); err != nil {
		return err
	}
	if res.SessionPass, err = timeIt(n(500), func() error {
		st, err := m.Run(ctx, sb.ID, "x = 1 + 1", 0, nil)
		if err == nil && st.Code != 0 {
			err = fmt.Errorf("session run exited %d", st.Code)
		}
		return err
	}); err != nil {
		return err
	}

	// Give the sandbox some state worth preserving before snapshotting and
	// forking it: a guest with more touched memory takes longer to write.
	if st, err := m.Run(ctx, sb.ID, "state = os.urandom(4096) * (64 * 256)", time.Minute, nil); err != nil || st.Code != 0 {
		return fmt.Errorf("prepare state: %v %+v", err, st)
	}

	// Snapshot of a live sandbox.
	step("snapshot x%d", n(20))
	var snapTotal, snapWrite []float64
	for i := 0; i < n(20); i++ {
		s, err := m.Snapshot(ctx, sb.ID)
		if err != nil {
			return err
		}
		snapTotal = append(snapTotal, s.PauseMs+s.WriteMs+s.ResumeMs)
		snapWrite = append(snapWrite, s.WriteMs)
		_ = m.DeleteSnapshot(s.ID)
	}
	res.SnapshotTotal, res.SnapshotWrite = summarize(snapTotal), summarize(snapWrite)

	// Fork of N: one call, N children ready.
	for _, k := range []int{1, 2, 3, 4, 8, 16} {
		step("fork of %d x%d", k, n(15))
		var tot, snap, rest []float64
		for i := 0; i < n(15); i++ {
			r, err := m.Fork(ctx, sb.ID, k)
			if err != nil {
				return err
			}
			tot, snap, rest = append(tot, r.TotalMs), append(snap, r.SnapshotMs), append(rest, r.RestoreMs)
			for _, c := range r.Children {
				_ = m.Destroy(c.ID)
			}
		}
		res.Fork = append(res.Fork, ForkRow{Children: k, Total: summarize(tot), Snapshot: summarize(snap), Restore: summarize(rest)})
	}
	_ = m.Destroy(sb.ID)

	// First touch: what lazy restore costs later.
	step("first-touch cost (uffd backend)")
	if res.FirstTouch, err = measureFirstTouch(ctx, m, "uffd", n(7)); err != nil {
		return err
	}

	// Memory: what an idle VM costs the host.
	memOf := func(ids []string) MemRow {
		row := MemRow{VMs: len(ids), GuestMiB: 256}
		for _, id := range ids {
			st, err := m.MachineStats(id)
			if err != nil {
				continue
			}
			row.RssMiB += float64(st.RssKB) / 1024
			row.PssMiB += float64(st.PssKB) / 1024
			row.PrivateDirtyMB += float64(st.PrivateDirtyKB) / 1024
		}
		r := func(x float64) float64 { return math.Round(x/float64(len(ids))*10) / 10 }
		row.RssMiB, row.PssMiB, row.PrivateDirtyMB = r(row.RssMiB), r(row.PssMiB), r(row.PrivateDirtyMB)
		return row
	}
	step("memory accounting")
	var ids []string
	for i := 0; i < 10; i++ {
		c, err := m.Create(ctx, sandbox.CreateOptions{Cold: true})
		if err != nil {
			return err
		}
		ids = append(ids, c.ID)
	}
	time.Sleep(500 * time.Millisecond)
	res.MemCold = memOf(ids)
	for _, id := range ids {
		_ = m.Destroy(id)
	}

	// Concurrency: start many, make every one of them do work, measure.
	step("%d concurrent sandboxes", *concurrent)
	ids = make([]string, *concurrent)
	par := 16
	sem := make(chan struct{}, par)
	var wg sync.WaitGroup
	var mu sync.Mutex
	answered := 0
	t := time.Now()
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			c, err := m.Create(ctx, sandbox.CreateOptions{})
			if err != nil {
				step("create %d: %v", i, err)
				return
			}
			ids[i] = c.ID
		}()
	}
	wg.Wait()
	res.Concurrent.StartAllMs = math.Round(float64(time.Since(t).Microseconds())/10) / 100
	for i, id := range ids {
		if id == "" {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			var got []byte
			st, err := m.Run(ctx, id, fmt.Sprintf("print(%d * 2)", i), 30*time.Second, func(_ string, p []byte) { got = append(got, p...) })
			if err == nil && st.Code == 0 && string(got) == fmt.Sprintf("%d\n", i*2) {
				mu.Lock()
				answered++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	time.Sleep(500 * time.Millisecond)
	live := ids[:0]
	for _, id := range ids {
		if id != "" {
			live = append(live, id)
		}
	}
	res.MemRestored = memOf(live)
	res.Concurrent.VMs = len(live)
	res.Concurrent.Parallelism = par
	res.Concurrent.TotalPssMiB = math.Round(res.MemRestored.PssMiB * float64(len(live)))
	res.Concurrent.AllAnswered = answered == len(live) && len(live) == *concurrent
	for _, id := range live {
		wg.Add(1)
		go func() { defer wg.Done(); _ = m.Destroy(id) }()
	}
	wg.Wait()
	m.Close()

	// The file backend (Firecracker's default restore), for comparison.
	step("file backend: restore x%d, first-touch, memory", n(100))
	{
		fm, _, err := newManager(hostOpts{runDir: "run-bench", restore: "file", logLevel: slog.LevelError})
		if err != nil {
			return err
		}
		if _, err := fm.Warm(ctx, TemplatePrelude); err != nil {
			fm.Close()
			return err
		}
		var xs []float64
		for i := 0; i < n(100); i++ {
			c, err := fm.Create(ctx, sandbox.CreateOptions{})
			if err != nil {
				fm.Close()
				return err
			}
			xs = append(xs, c.ReadyMs)
			_ = fm.Destroy(c.ID)
		}
		res.RestoreFile = summarize(xs)
		if res.FirstTouchFile, err = measureFirstTouch(ctx, fm, "file", n(7)); err != nil {
			fm.Close()
			return err
		}
		var fids []string
		for i := 0; i < 20; i++ {
			c, err := fm.Create(ctx, sandbox.CreateOptions{})
			if err != nil {
				fm.Close()
				return err
			}
			fids = append(fids, c.ID)
			if _, err := fm.Run(ctx, c.ID, fmt.Sprintf("print(%d * 2)", i), 30*time.Second, nil); err != nil {
				fm.Close()
				return err
			}
		}
		time.Sleep(500 * time.Millisecond)
		row := MemRow{VMs: len(fids), GuestMiB: 256}
		for _, id := range fids {
			if st, err := fm.MachineStats(id); err == nil {
				row.RssMiB += float64(st.RssKB) / 1024
				row.PssMiB += float64(st.PssKB) / 1024
				row.PrivateDirtyMB += float64(st.PrivateDirtyKB) / 1024
			}
		}
		r1 := func(x float64) float64 { return math.Round(x/float64(len(fids))*10) / 10 }
		row.RssMiB, row.PssMiB, row.PrivateDirtyMB = r1(row.RssMiB), r1(row.PssMiB), r1(row.PrivateDirtyMB)
		res.MemRestoredFile = row
		fm.Close()
	}

	// The same two start-up measurements under the jailer.
	if os.Geteuid() == 0 {
		step("jailer: cold boot x%d, restore x%d", n(30), n(100))
		jm, _, err := newManager(hostOpts{runDir: "run-bench", jailer: true, logLevel: slog.LevelError})
		if err != nil {
			res.JailerNote = "jailer not measured: " + err.Error()
		} else {
			var jc, jr []float64
			for i := 0; i < n(30); i++ {
				c, err := jm.Create(ctx, sandbox.CreateOptions{Cold: true})
				if err != nil {
					jm.Close()
					return err
				}
				jc = append(jc, c.ReadyMs)
				_ = jm.Destroy(c.ID)
			}
			if _, err := jm.Warm(ctx, TemplatePrelude); err != nil {
				jm.Close()
				return err
			}
			for i := 0; i < n(100); i++ {
				c, err := jm.Create(ctx, sandbox.CreateOptions{})
				if err != nil {
					jm.Close()
					return err
				}
				jr = append(jr, c.ReadyMs)
				_ = jm.Destroy(c.ID)
			}
			jm.Close()
			a, b := summarize(jc), summarize(jr)
			res.ColdBootJailer, res.RestoreJailer = &a, &b
		}
	} else {
		res.JailerNote = "jailer not measured: benchmark was not run as root"
	}

	b, _ := json.MarshalIndent(res, "", "  ")
	if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
		return err
	}
	if *md != "" {
		if err := os.WriteFile(*md, []byte(renderResults(res, prev)), 0o644); err != nil {
			return err
		}
	}
	step("wrote %s", *out)
	fmt.Printf("cold boot p50 %.1f ms | restore p50 %.1f ms | fork of 3 p50 %.1f ms | exec p50 %.2f ms\n",
		res.ColdBoot.P50, res.Restore.P50, res.Fork[2].Total.P50, res.ExecTrue.P50)
	return nil
}
