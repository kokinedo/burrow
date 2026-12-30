package sandbox

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Snapshot pauses a sandbox, writes its device state and full guest memory to
// disk, and resumes it. The sandbox keeps running; the snapshot can be restored
// any number of times.
func (m *Manager) Snapshot(ctx context.Context, id string) (SnapshotInfo, error) {
	s, err := m.snapshot(ctx, id)
	if err != nil {
		return SnapshotInfo{}, err
	}
	return s.info, nil
}

func (m *Manager) snapshot(ctx context.Context, id string) (*snapshot, error) {
	sb, err := m.get(id)
	if err != nil {
		return nil, err
	}
	// Exclusive: wait for in-flight execs, and hold new ones off, so the
	// image never contains half of a host/guest conversation.
	sb.op.Lock()
	defer sb.op.Unlock()

	snapID := newID("snap-")
	s := &snapshot{
		statePath: filepath.Join(m.cfg.SnapshotDir, snapID+".state"),
		memPath:   filepath.Join(m.cfg.SnapshotDir, snapID+".mem"),
	}
	t := time.Now()
	if err := sb.m.Pause(ctx); err != nil {
		return nil, fmt.Errorf("pause: %w", err)
	}
	pauseMs := msSince(t)
	t = time.Now()
	snapErr := sb.m.Snapshot(ctx, s.statePath, s.memPath)
	writeMs := msSince(t)
	t = time.Now()
	// Resume even if the snapshot failed and even if the caller's context
	// is already cancelled: a paused VM nobody will resume is a leak.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	resumeErr := sb.m.Resume(rctx)
	cancel()
	if resumeErr != nil {
		_ = os.Remove(s.statePath)
		_ = os.Remove(s.memPath)
		_ = m.Destroy(id)
		return nil, fmt.Errorf("resume after snapshot failed, sandbox destroyed: %w", resumeErr)
	}
	if snapErr != nil {
		_ = os.Remove(s.statePath)
		_ = os.Remove(s.memPath)
		return nil, fmt.Errorf("snapshot: %w", snapErr)
	}
	var size int64
	for _, p := range []string{s.statePath, s.memPath} {
		if fi, err := os.Stat(p); err == nil {
			size += fi.Size()
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		_ = os.Remove(s.statePath)
		_ = os.Remove(s.memPath)
		return nil, ErrClosed
	}
	s.info = SnapshotInfo{
		ID: snapID, Source: id, VCPUs: sb.info.VCPUs, MemMiB: sb.info.MemMiB, Bytes: size,
		Created: time.Now(), Session: sb.info.Session,
		PauseMs: pauseMs, WriteMs: writeMs, ResumeMs: msSince(t),
	}
	m.snapshots[snapID] = s
	return s, nil
}

// Snapshots lists snapshots, oldest first.
func (m *Manager) Snapshots() []SnapshotInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SnapshotInfo, 0, len(m.snapshots))
	for _, s := range m.snapshots {
		out = append(out, s.info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Created.Before(out[j].Created) })
	return out
}

// DeleteSnapshot removes a snapshot's files. Sandboxes already restored from
// it are unaffected: their memory mapping holds the file's inode, and the disk
// space is released when the last of them exits.
func (m *Manager) DeleteSnapshot(id string) error {
	m.mu.Lock()
	s := m.snapshots[id]
	if s == nil {
		m.mu.Unlock()
		return fmt.Errorf("snapshot %s: %w", id, ErrNotFound)
	}
	delete(m.snapshots, id)
	if m.template == id {
		m.template = ""
	}
	m.mu.Unlock()
	_ = os.Remove(s.statePath)
	return os.Remove(s.memPath)
}

// ForkResult reports a fork.
type ForkResult struct {
	Parent   string       `json:"parent"`
	Snapshot SnapshotInfo `json:"snapshot"`
	Children []Info       `json:"children"`
	// SnapshotMs is how long the parent was unavailable (pause, write,
	// resume). RestoreMs is the wall time to bring all children up in
	// parallel. TotalMs is the whole call.
	SnapshotMs float64 `json:"snapshot_ms"`
	RestoreMs  float64 `json:"restore_ms"`
	TotalMs    float64 `json:"total_ms"`
}

// Fork snapshots a running sandbox and starts n children from that instant.
// Each child has the parent's exact memory and filesystem state, including a
// live interpreter session, and diverges independently from then on. The
// parent keeps running.
//
// The snapshot is ephemeral: once every child holds its private mapping of the
// memory file, the files are unlinked.
func (m *Manager) Fork(ctx context.Context, id string, n int) (ForkResult, error) {
	if n < 1 || n > m.cfg.MaxSandboxes {
		return ForkResult{}, fmt.Errorf("%w: fork count must be 1..%d", ErrInvalid, m.cfg.MaxSandboxes)
	}
	start := time.Now()
	s, err := m.snapshot(ctx, id)
	if err != nil {
		return ForkResult{}, err
	}
	defer func() { _ = m.DeleteSnapshot(s.info.ID) }()
	res := ForkResult{Parent: id, Snapshot: s.info, SnapshotMs: msSince(start), Children: make([]Info, n)}

	t := time.Now()
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res.Children[i], errs[i] = m.Create(ctx, CreateOptions{Snapshot: s.info.ID, parent: id})
		}()
	}
	wg.Wait()
	res.RestoreMs = msSince(t)
	for _, err := range errs {
		if err != nil {
			// All or nothing: a partial fork would leave the caller
			// guessing which children exist.
			for _, c := range res.Children {
				if c.ID != "" {
					_ = m.Destroy(c.ID)
				}
			}
			return ForkResult{}, fmt.Errorf("fork: %w", err)
		}
	}
	res.TotalMs = msSince(start)
	return res, nil
}

// Warm builds the template snapshot: it cold-boots one microVM, starts the
// Python session and runs prelude in it (typically imports), snapshots it and
// throws the VM away. Afterwards Create restores from the template instead of
// booting, which is where the fast start comes from.
func (m *Manager) Warm(ctx context.Context, prelude string) (SnapshotInfo, error) {
	info, err := m.Create(ctx, CreateOptions{Cold: true})
	if err != nil {
		return SnapshotInfo{}, err
	}
	defer func() { _ = m.Destroy(info.ID) }()
	st, err := m.Run(ctx, info.ID, prelude, time.Minute, nil)
	if err != nil {
		return SnapshotInfo{}, fmt.Errorf("warm prelude: %w", err)
	}
	if st.Code != 0 {
		return SnapshotInfo{}, fmt.Errorf("warm prelude exited with status %d", st.Code)
	}
	s, err := m.snapshot(ctx, info.ID)
	if err != nil {
		return SnapshotInfo{}, err
	}
	m.mu.Lock()
	old := m.template
	m.template = s.info.ID
	s.info.Template = true
	out := s.info
	m.mu.Unlock()
	if old != "" {
		_ = m.DeleteSnapshot(old)
	}
	return out, nil
}
